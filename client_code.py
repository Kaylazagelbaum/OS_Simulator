import json
import socket
import random
import threading


def ask_choice_str(prompt, allowed):
    """ This helper functions prompts a user to answer given a few choices and validates that the user's answer is one of those choices."""

    allowed_list = [a.strip().lower() for a in allowed]

    while True:
        try:
            choice = str(input(prompt).strip().lower())
            if choice in allowed_list:
                return choice
            else:
                print("please enter a valid option")
        except ValueError:
            print("please enter a valid option")


SERVER_IP = 'localhost'
SERVER_PORT = 7070 # random, above 1024


class ClientSocketThread(threading.Thread):
    """ This thread creates a socket to connect the client to the master server and prints statements to keep the user informed. Once the socket
        is established, the client informs the master which number it is."""
    def __init__(self, user_num):
        super().__init__()
        self.client_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
        self.user_num = user_num

    def run(self):
        # create the socket
        try:
            self.client_socket.connect((SERVER_IP, SERVER_PORT))
            self.client_socket.send((f"client_{self.user_num}" + "\n").encode("utf-8"))
            print(f"client_{self.user_num} connected to server")
        except ConnectionRefusedError:
            print("Connection refused")
            self.client_socket.close()

    def get_client_socket(self):
        return self.client_socket

    def disconnect(self):
        """keep the socket open to receive completion messages after the user is done submitting jobs"""

        ask_choice_str("Waiting for final results. Type 'quit' to exit: ", ["quit"])
        try:
            self.client_socket.sendall("disconnected\n".encode("utf-8"))
        except OSError:
            pass
        try:
            self.client_socket.shutdown(socket.SHUT_RDWR) # fully closes the connection
        except OSError:
            pass
        self.client_socket.close()
        print("Client disconnected")


class UserInputThread(threading.Thread):
    """ Creates a user input thread for the specified client socket. """

    def __init__(self, client_socket_instance):
        super().__init__()
        self.local_client_socket = client_socket_instance.get_client_socket()

    def run(self):
        """ Runs a continuous loop to prompt the user for job submissions until the user chooses to stop. For each job, the user specifies if it is
            type a or b, and the job id is assigned randomly."""

        while True:
            job_response = ask_choice_str("Select a job type (a or b): ", ["a", "b"])
            if job_response == "a":
                job_type = "a"
            elif job_response == "b":
                job_type = "b"

            # assign a random job id
            # the id will be saved as a string not an integer
            job_id =random.randint(10000, 99999)
            job = (job_type, job_id)

            if job is None:
                print("No job available")
                break

            try:
                self.local_client_socket.sendall((json.dumps(job) + "\n").encode("utf-8"))
                print(f"SENT job {job_id} to master")
                # Uncomment the following line to view what the package looks like, it should be ["job_type", "5_digit_job_id"]
                # print("JSON =" + json.dumps(job))

            except (BrokenPipeError, OSError):
                print("Server connection lost")
                break
            # ask if the user wants to submit another job
            choice = ask_choice_str("Do you want to submit another job? (y or n): ", ["y", "n"])
            if choice == "y":
                continue
            else:
                break


class ClientReceiverThread(threading.Thread):
    """Gets completion messages from the master and informs the user"""

    def __init__(self, client_socket_instance):
        super().__init__(daemon=True)
        self.local_client_socket = client_socket_instance.get_client_socket()

    def run(self):
        """Uses a reader to avoid batch messages"""

        reader = self.local_client_socket.makefile("r", encoding="utf-8")
        try:
            for line in reader:
                line = line.strip()
                if line == "":
                    continue
                print(f"\n{line}")
        except OSError as e:
            print(f"Error: {e}")







