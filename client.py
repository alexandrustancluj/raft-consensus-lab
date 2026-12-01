import sys
import grpc
import raft_pb2 as pb2
import raft_pb2_grpc as pb2_grpc

SERVER_ADDRESS = None
SERVER_PORT = None


def get_stub():
    if SERVER_ADDRESS is None or SERVER_PORT is None:
        print("Not connected to any server. Use: connect <address> <port>")
        return None
    channel = grpc.insecure_channel(f"{SERVER_ADDRESS}:{SERVER_PORT}")
    return pb2_grpc.ServiceStub(channel)


def connect(address, port):
    global SERVER_ADDRESS, SERVER_PORT
    SERVER_ADDRESS = address
    SERVER_PORT = port


def get_leader():
    stub = get_stub()
    if not stub:
        return
    try:
        response = stub.GetLeader(pb2.EmptyMessage())
        if response.address:
            print(f"{response.leader} {response.address}")
        else:
            print("Nothing")
    except grpc.RpcError:
        print("Server is not available")


def suspend(period):
    stub = get_stub()
    if not stub:
        return
    try:
        stub.Suspend(pb2.PeriodMessage(period=period))
    except grpc.RpcError:
        print("Server is not available")


def getVal(key):
    stub = get_stub()
    if not stub:
        return
    try:
        response = stub.GetVal(pb2.KeyMessage(key=key))
        print(response.value)
    except grpc.RpcError:
        print("Server is not available")


def setVal(key, value):
    stub = get_stub()
    if not stub:
        return
    try:
        response = stub.SetVal(pb2.KeyValMessage(key=key, value=value))
        if not response.success:
            print("Something went wrong")
    except grpc.RpcError:
        print("Server is not available")


def check(intended_args, received_args):
    if received_args < intended_args:
        print("Not enough arguments")
        return True
    elif received_args > intended_args:
        print("Too many arguments")
        return True
    return False


def quit_client():
    print("The client ends")
    sys.exit()


def client():
    print("The client starts")
    while True:
        try:
            input_buffer = input("> ").strip()
            if not input_buffer:
                continue

            parts = input_buffer.split()
            command = parts[0]
            command_args = parts[1:]

            if command == "connect":
                if not check(2, len(command_args)):
                    connect(command_args[0], command_args[1])
            elif command == "getleader":
                if not check(0, len(command_args)):
                    get_leader()
            elif command == "suspend":
                if not check(1, len(command_args)):
                    suspend(int(command_args[0]))
            elif command == "quit":
                if not check(0, len(command_args)):
                    quit_client()
            elif command == "getval":
                if not check(1, len(command_args)):
                    getVal(command_args[0])
            elif command == "setval":
                if not check(2, len(command_args)):
                    setVal(command_args[0], command_args[1])
            else:
                print(f"command: {command}, is not supported")
        except KeyboardInterrupt:
            sys.exit()


if __name__ == "__main__":
    client()
