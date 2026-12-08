from client_connection import *
def main():

    client_socket2 = ClientSocketThread(2)

    user2_input_thread = UserInputThread(client_socket2)


    client_socket2.start()

    client_socket2.join()


    user2_input_thread.start()


    user2_input_thread.join()

if __name__ == "__main__":
    main()
