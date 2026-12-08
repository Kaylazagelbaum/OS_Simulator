from client_connection import *

def main():
    client_socket1 = ClientSocketThread(1)

    user1_input_thread = UserInputThread(client_socket1)


    client_socket1.start()

    client_socket1.join()


    user1_input_thread.start()


    user1_input_thread.join()


if __name__ == "__main__":
    main()
