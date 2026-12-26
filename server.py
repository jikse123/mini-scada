import asyncio, os, secrets, time, struct
from pathlib import Path
from aiohttp import web, WSMsgType

base = Path(__file__).resolve().parent

token = os.environ['VIEW_KEY']
camera_key = os.environ['CAMERA_KEY']

if min(len(token), len(camera_key)) < 20 or token == camera_key:
    raise ValueError('Use two different keys of 20+ characters')

camera = None
latest = None
change = asyncio.Condition()
viewers = 0

def ms():
    return int(time.monotonic() * 1000)


async def ingest(request):
    global latest, camera

    ws = web.WebSocketResponse(
        max_msg_size=65536,
        compress=False,
        heartbeat=18
    )

    await ws.prepare(request)

    try:
        print("CAM3 WSS OPEN /camera", flush=True)

        try:
            auth = await ws.receive(timeout=6)
        except asyncio.TimeoutError:
            print("CAM AUTH TIMEOUT", flush=True)
            return ws

        if auth.type != WSMsgType.TEXT or not secrets.compare_digest(
            auth.data.encode(), camera_key.encode()
        ):
            if auth.type == WSMsgType.TEXT:
                print("CAM3 AUTH DENIED", flush=True)
                await ws.send_str('DENIED')
            else:
                print("CAM AUTH NO TEXT", auth.type, flush=True)

            await ws.close(code=4003)
            return ws

        print("CAM3 AUTH OK", flush=True)

        previous = camera
        camera = ws

        if previous:
            print("CAM3 REPLACE PREVIOUS", flush=True)
            asyncio.create_task(previous.close())

        async def respond():
            status = 'GO' if viewers else 'IDLE'
            await ws.send_str(status)
            print('CAM3 REPLY SENT', status, flush=True)

        await respond()

        deadline = time.monotonic() + 5
        first = True

        while ws is camera:
            try:
                msg = await ws.receive(
                    timeout=1 if first else 12
                )
            except asyncio.TimeoutError:
                if first and time.monotonic() < deadline:
                    await respond()
                    continue

                print("CAM3 NO FOLLOWUP", flush=True)
                break

            if ws is not camera:
                break

            if msg.type in (
                WSMsgType.CLOSE,
                WSMsgType.CLOSED,
                WSMsgType.ERROR
            ):
                break

            if first:
                print("CAM3 FOLLOWUP", msg.type.name, flush=True)

            first = False

            if msg.type == WSMsgType.TEXT and msg.data == '?':
                await ws.send_str('GO' if viewers else 'IDLE')
                continue

            if msg.type != WSMsgType.BINARY or len(msg.data) < 13:
                break

            stamp, power = struct.unpack('!QB', msg.data[:9])
            frame = msg.data[9:]

            age = int(time.time() * 1000) - stamp

            if age < -500 or age > 650:
                await ws.send_str('LATE')
                continue

            if not frame.startswith(b'\xff\xd8'):
                break

            if not frame.endswith(b'\xff\xd9'):
                break

            if viewers:
                if not latest:
                    print("CAM3 JPEG OK", flush=True)

                async with change:
                    latest = (
                        ms() - max(0, age),
                        power,
                        frame
                    )
                    change.notify_all()

            await ws.send_str('OK' if viewers else 'IDLE')

    except (asyncio.TimeoutError, ConnectionError):
        pass

    finally:
        print("CAM3 CLOSED", ws.close_code, flush=True)

        if camera is ws:
            camera = None
            latest = None

    return ws


async def home(request):
    return web.Response(
        text=(base / 'index.html').read_text('utf8'),
        content_type='text/html',
        headers={
            'Cache-Control': 'no-store',
            'X-Frame-Options': 'DENY',
            'Referrer-Policy': 'no-referrer'
        }
    )


async def stream(request):
    global viewers

    ws = web.WebSocketResponse(
        heartbeat=10,
        max_msg_size=256,
        compress=False
    )

    await ws.prepare(request)

    counted = False

    try:
        msg = await ws.receive(timeout=5)

        if msg.type != WSMsgType.TEXT or not secrets.compare_digest(
            msg.data.encode(), token.encode()
        ):
            await ws.close(code=4003)
            return ws

        if viewers >= 4:
            await ws.close(code=4004)
            return ws

        viewers += 1
        counted = True

        await ws.send_str('ready')

        last = None
        pending = {}
        seq = 0

        async def sender():
            nonlocal last, seq

            while not ws.closed:

                async with change:
                    await change.wait_for(
                        lambda: latest is not None
                        and latest is not last
                    )
                    last = latest

                stamp, power, jpg = last

                if pending and ms() - min(pending.values()) > 4000:
                    await ws.close(code=4008)
                    return

                if len(pending) >= 3 or ms() - stamp > 500:
                    continue

                seq += 1
                pending[seq] = stamp

                await ws.send_bytes(
                    struct.pack('!IB', seq, power) + jpg
                )

        task = asyncio.create_task(sender())

        try:
            async for msg in ws:

                if msg.type != WSMsgType.TEXT:
                    break

                if msg.data.isdecimal():
                    k = int(msg.data)

                    if k in pending:
                        await ws.send_str(
                            'ack ' + str(k) + ' ' +
                            str(ms() - pending.pop(k))
                        )

        finally:
            task.cancel()
            await asyncio.gather(
                task,
                return_exceptions=True
            )

    except (asyncio.TimeoutError, ConnectionError):
        pass

    finally:
        if counted:
            viewers -= 1

    return ws


async def version(request):
    return web.Response(
        text="CAM3",
        headers={'Cache-Control': 'no-store'}
    )


app = web.Application()

app.router.add_get('/version', version)
app.router.add_get('/', home)
app.router.add_get('/video', stream)
app.router.add_get('/camera', ingest)

if __name__ == '__main__':
    web.run_app(
        app,
        host='0.0.0.0',
        port=int(os.getenv('PORT', '10000')),
        access_log=None
    )
