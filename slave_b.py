from slave_class import *

def main():
    slave_b_socket_thread = SlaveSocketThread("slave_b")
    slave_b_socket_thread.start()

if __name__ == '__main__':
    main()
