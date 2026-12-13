import threading
import socket
import time
import json
import queue

SERVER_IP = 'localhost'
SERVER_PORT = 7070


class SlaveSocketThread(threading.Thread):
    """ Creates a socket thread to communicate with the master. Assesses the slave type and assigns the proper queue and lock accordingly."""

    def __init__(self, slave_type):
        super().__init__()
        self.slave_type = slave_type
        self.slave_socket = socket.socket(socket.AF_INET, socket.SOCK_STREAM)

    def run(self):
        """ Attempts to connect to the master, prints an error and closes the socket if the connection fails. Once connected it creates an instance of the
            job receiver thread using the appropriate lock and queue. The job receiver thread extracts the job type and job id from the queue and passes it
            back to the slave socket thread. The slave socket thread executes the job and sends a message to the master when it is finished."""

        try:
            self.slave_socket.connect((SERVER_IP, SERVER_PORT))
            self.slave_socket.sendall((self.slave_type + "\n").encode("utf-8"))
            print("Connected to server")

            local_job_queue = queue.Queue()

            job_receiver = JobReceiverThread(self.slave_socket, local_job_queue)
            job_receiver.start()

            while True:
                job = local_job_queue.get()
                if job is None:
                    break
                job_type, job_id, job_time, client = job
                print(f"RECEIVED job {job_id} from master")
                message = self.execute_job(job_id, float(job_time), client)
                self.slave_socket.sendall((json.dumps(message) + "\n").encode("utf-8"))

        except ConnectionRefusedError:
            print("Connection refused")
            self.slave_socket.close()

    @staticmethod
    def execute_job(job_id, job_time, client):
        """ Prints statements for user clarity and sleeps for the specified amount of time. Returns a message indicating the job id of the completed job
        and which client it was from. Format of message is: print_statement | job_id | job_time | client"""
        print(f"EXECUTING Job {job_id}")
        time.sleep(job_time)
        print(f"COMPLETED Job {job_id}")
        return (f"Completed Job {job_id}", job_id, job_time, client)


class JobReceiverThread(threading.Thread):
    """ This thread class is responsible for getting the next job and returning the information for further use. """

    def __init__(self, slave_socket, job_queue):
        super().__init__(daemon=True)
        self.data = None
        self.slave_socket = slave_socket
        self.local_job_queue = job_queue

    def run(self):
        reader = self.slave_socket.makefile("r", encoding="utf-8")
        try:
            for line in reader:
                if line.strip():
                    self.local_job_queue.put(json.loads(line))
            # prints a disconnect message if the master closed the connection
            print("Master diconnected, shutting down slave")
        except (OSError, json.JSONDecodeError) as e:
            print(f"Error: {e}")
        finally:
            self.local_job_queue.put(None)
