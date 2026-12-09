from slave_class import *

def main():
    slave_a_socket_thread = SlaveSocketThread("slave_a")
    slave_a_socket_thread.start()

if __name__ == '__main__':
    main()
