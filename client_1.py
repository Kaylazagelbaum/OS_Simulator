from client_code import *

def main():
    # create main client socket thread
    client_socket1 = ClientSocketThread(1)

    # create input thread
    user1_input_thread = UserInputThread(client_socket1)

    # start and join client
    client_socket1.start()
    client_socket1.join()

    # create and start receiver
    receiver = ClientReceiverThread(client_socket1)
    receiver.start()

    # start and join input thread
    user1_input_thread.start()
    user1_input_thread.join()

    # wait for final messages and disconnect
    client_socket1.disconnect()

if __name__ == "__main__":
    main()

