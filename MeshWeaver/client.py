
import asyncio


class ClientNode(asyncio.DatagramProtocol):

    def __init__(self, response_future):
        self.response_future = response_future

    def connection_made(self, transport):
        self.transport = transport

        message = "Hello Server! This is Node B."

        print("Client Node started.")
        print("Sending message to Server Node...")

        self.transport.sendto(
            message.encode(),
            ("127.0.0.1", 9999)
        )

    def datagram_received(self, data, addr):
        response = data.decode()

        print(f"\nResponse received: {response}")

        if not self.response_future.done():
            self.response_future.set_result(response)


async def main():

    loop = asyncio.get_running_loop()

    response_future = loop.create_future()

    transport, protocol = await loop.create_datagram_endpoint(
        lambda: ClientNode(response_future),
        local_addr=("127.0.0.1", 0)
    )

    try:
        await asyncio.wait_for(response_future, timeout=5)
    except asyncio.TimeoutError:
        print("Server did not respond.")
    finally:
        transport.close()


if __name__ == "__main__":
    asyncio.run(main())
