import asyncio
import random
from datetime import datetime


class Client:
    # определение атрибутов и методов
    def __init__(self, host, port, client_id):
        self.host = host
        self.port = port
        self.client_id = client_id
        self.request_counter = 0
        self.log_file = f"client_{client_id}.log"
        self.сount_alive = 0
        self.request = f"[{self.request_counter}] PING"
        self.send_time = None
        self.last_send_time = None
        
    # создание запроса и отправка
    async def send_ping(self, writer):
        while True:
            delay = random.randint(300, 3000) / 1000
            await asyncio.sleep(delay)
            self.request = f"[{self.request_counter}] PING"
            self.request_counter += 1
            self.send_time = datetime.now()
            writer.write((self.request + "\n").encode())
            await writer.drain()
    # ожидание ответа и вызов логирования 
    async def handle_response(self, reader):
        while True:
            data = await reader.readline()
            if not data:
                break
            message = data.decode().strip()
            receive_time = datetime.now()
            if 'keepalive' in data.decode():
                self.log_message(receive_time,self.request, message, is_keepalive=True)
                self.сount_alive+=1
            elif (datetime.now() - self.send_time).total_seconds() > 1.0 or (self.send_time - self.last_send_time).total_seconds() < 1.0 :
                self.log_message(datetime.now(),self.request, message , is_timeout=True)
            else:
                self.log_message(receive_time,self.request, message, is_request=True)
                
        self.last_send_time = self.send_time
    # запись лог файла 
    def log_message(self, time, request, message, is_request=False, is_timeout=False, is_keepalive=False):
        with open(self.log_file, "a") as f:
            if is_keepalive:
                f.write(f"keepalive\n")
            elif is_request:
                f.write(f"{time.strftime('%Y-%m-%d')};{time.strftime('%H:%M:%S.%f')};{request[1:].split(']')[0]},PING;{time.strftime('%H:%M:%S.%f')};{message}\n")
            elif is_timeout:
                f.write(f"{time.strftime('%Y-%m-%d')};{time.strftime('%H:%M:%S.%f')};{request[1:].split(']')[0]},PING;{time.strftime('%H:%M:%S.%f')};таймаут\n")
            
    # подклчение к серверу и запуск паралельной обработки отправки и получения сообщений
    async def start(self):
        reader, writer = await asyncio.open_connection(self.host, self.port)
        self.last_send_time = datetime.now()
        try:
            await asyncio.gather(self.send_ping(writer), self.handle_response(reader))
        finally:
            writer.close()
            await writer.wait_closed()

if __name__ == "__main__":
    client = Client("127.0.0.1", 8888, 1)
    asyncio.run(client.start())
