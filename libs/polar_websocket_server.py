import asyncio
import json
import websockets

servers = {}          # server_name -> websocket
discord_clients = set()  # alla discord-anslutningar


async def handle_client(ws, path):
    client_id = None
    kind = None  # "server" eller "discord"

    print("[ws] ny klient ansluten")

    try:
        async for message in ws:
            # första meddelandet: register:...
            if kind is None:
                if message.startswith("register:"):
                    tag = message.split(":", 1)[1]

                    if tag.lower() == "discord":
                        kind = "discord"
                        client_id = "discord"
                        discord_clients.add(ws)
                        print("[ws] registrerade DISCORD-klient")
                    else:
                        kind = "server"
                        client_id = tag
                        servers[client_id] = ws
                        print(f"[ws] registrerade server '{client_id}'")
                    continue
                else:
                    # om vi inte får register, anta discord-klient
                    kind = "discord"
                    client_id = "discord"
                    discord_clients.add(ws)
                    print("[ws] antog DISCORD-klient (ingen register-rad)")

            # ---------- DATA FRÅN SERVER ---------- #
            if kind == "server":
                # skicka ALLT från servern till alla discord-klienter (JSON, cmd, you name it)
                print(f"[ws] från server {client_id}: {message}")
                dead = []
                for d in discord_clients:
                    try:
                        await d.send(message)
                    except Exception as e:
                        print(f"[ws] kunde inte skicka till discord: {e}")
                        dead.append(d)
                for d in dead:
                    discord_clients.discard(d)
                continue

            # ---------- DATA FRÅN DISCORD ---------- #
            if kind == "discord":
                print(f"[ws] från discord: {message}")

                # gammal stil: to:SERVER|payload
                if message.startswith("to:"):
                    rest = message[3:]
                    if "|" not in rest:
                        continue
                    target_name, payload = rest.split("|", 1)
                    target_ws = servers.get(target_name)
                    if target_ws:
                        try:
                            await target_ws.send(payload)
                        except Exception as e:
                            print(f"[ws] kunde inte skicka till server {target_name}: {e}")
                    else:
                        print(f"[ws] okänd server '{target_name}'")
                    continue

                # försök tolka som JSON
                try:
                    obj = json.loads(message)
                except Exception:
                    # inte JSON → broadcasta bara till alla servrar
                    for s in list(servers.values()):
                        try:
                            await s.send(message)
                        except Exception as e:
                            print(f"[ws] kunde inte skicka (icke-json) till server: {e}")
                    continue

                msg_type = obj.get("type")
                target_server = obj.get("server")

                # ny grej: discord_chat
                if msg_type == "discord_chat":
                    if target_server and target_server != "ALL":
                        targets = [servers.get(target_server)] if servers.get(target_server) else []
                    else:
                        targets = list(servers.values())

                    for s in targets:
                        if s is None:
                            continue
                        try:
                            await s.send(message)
                        except Exception as e:
                            print(f"[ws] kunde inte skicka discord_chat till server: {e}")
                else:
                    # alla andra JSON → broadcasta till alla servrar
                    for s in list(servers.values()):
                        try:
                            await s.send(message)
                        except Exception as e:
                            print(f"[ws] kunde inte skicka json till server: {e}")

    finally:
        print("[ws] klient kopplade från")
        if kind == "discord":
            discord_clients.discard(ws)
        elif kind == "server" and client_id in servers and servers[client_id] is ws:
            del servers[client_id]


async def main():
    server = await websockets.serve(handle_client, "0.0.0.0", 8765)
    print("[ws] WebSocket-server startad på ws://0.0.0.0:8765")
    await server.wait_closed()


if __name__ == "__main__":
    asyncio.run(main())