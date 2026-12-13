from client_code import *

def main():
    # create main client socket thread
    client_socket2 = ClientSocketThread(2)

    # create input thread
    user2_input_thread = UserInputThread(client_socket2)

    # start and join client
    client_socket2.start()
    client_socket2.join()

    # create and start receiver
    receiver = ClientReceiverThread(client_socket2)
    receiver.start()

    # start and join input thread
    user2_input_thread.start()
    user2_input_thread.join()

    # wait for final messages and disconnect
    client_socket2.disconnect()

if __name__ == "__main__":
    main()

