import asyncio
import random
from datetime import datetime

class Server:
    # определение атрибутов и методов
    def __init__(self, host, port):
        self.host = host
        self.port = port
        self.clients = {}
        self.response_counter = 0
        self.log_file = "server.log"
        self.request = 0

    # обработка подключения и отправки/получения сообщения
    async def handle_client(self, reader, writer):
        # вывод информации о подключении
        client_id = len(self.clients) + 1
        self.clients[client_id] = writer
        addr = writer.get_extra_info('peername')
        print(f"Client {client_id} connected from {addr}")

        try:
            while True:
                # обрабатываем сообщение запроса
                data = await reader.readline()
                if not data:
                    break
                self.request = data.decode().strip()
                request_time = datetime.now()
                print(f"Received from client {client_id}: {self.request}")


                # игнорируем с вероятностью 10%
                if random.random() < 0.1:
                    self.log_message(request_time, self.request, response, is_ignored=True)
                    continue

                # ждём случайное время
                delay = random.randint(100, 1000) / 1000
                await asyncio.sleep(delay)

                # формируем ответ
                response = f"[{self.response_counter}/{self.request.split()[0][1:-1]}] PONG ({client_id})"
                self.response_counter += 1
                writer.write((response + "\n").encode())
                await writer.drain()

                # вызов логирования запрос/ответ
                self.log_message(datetime.now(), self.request, response, is_request=True)
        except Exception as e:
            print(f"Error with client {client_id}: {e}") 
        finally:
            del self.clients[client_id]
            writer.close()
            await writer.wait_closed()
    # сообщение keepalive отправка и логирование
    async def send_keepalive(self):
        while True:
            await asyncio.sleep(5)
            if not self.clients:
                continue
            response = f"[{self.response_counter}] keepalive"
            self.response_counter += 1
            for client_id, writer in list(self.clients.items()):
                try:
                    writer.write((response + "\n").encode())
                    await writer.drain()
                    self.log_message(datetime.now(), self.request, response, is_request=False)
                except Exception as e:
                    print(f"Error sending keepalive to client {client_id}: {e}")
                    del self.clients[client_id]
    # запись лог файла 
    def log_message(self, time,request, response, is_request=False, is_ignored=False):
        with open(self.log_file, "a") as f:
            if is_ignored:
                f.write(f"{time.strftime('%Y-%m-%d')};{time.strftime('%H:%M:%S.%f')};{request};(проигнорировано)\n")
            elif is_request:
                f.write(f"{time.strftime('%Y-%m-%d')};{time.strftime('%H:%M:%S.%f')};{request[1:].split(']')[0]},PING;{time.strftime('%H:%M:%S.%f')};{response}\n")
            
    # подклчение к серверу и запуск паралельной обработки отправки и получения сообщений
    async def start(self):
        server = await asyncio.start_server(self.handle_client, self.host, self.port)
        async with server:
            await asyncio.gather(server.serve_forever(), self.send_keepalive())

if __name__ == "__main__":
    server = Server("127.0.0.1", 8888)
    asyncio.run(server.start())
