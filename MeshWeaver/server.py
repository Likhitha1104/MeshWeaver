
import asyncio


class ServerNode(asyncio.DatagramProtocol):

    def connection_made(self, transport):
        self.transport = transport
        print("MeshWeaver Server is running on port 9999")

    def datagram_received(self, data, addr):
        message = data.decode()

        print(f"\nMessage received from {addr}")
        print(f"Client says: {message}")

        response = "Hello! Server received your message."

        self.transport.sendto(response.encode(), addr)
        print("Response sent to client.")


async def main():

    loop = asyncio.get_running_loop()

    transport, protocol = await loop.create_datagram_endpoint(
        ServerNode,
        local_addr=("127.0.0.1", 9999)
    )

    try:
        await asyncio.Future()
    finally:
        transport.close()


if __name__ == "__main__":
    asyncio.run(main())
