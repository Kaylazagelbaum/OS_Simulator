import random
import threading
import socket
import json
from collections import deque

""" Handles master logic, connections will be handled by other files.
    Sockets created in other files will be: client_1, client_2, slave_1, slave_2, listener.
    Master acts as a server for the Client-Master relationship, and a client for the Master-Slave relationship.
"""

# all the locks
job_queue_lock = threading.Lock()
workload_a_lock = threading.Lock()
workload_b_lock = threading.Lock()

# sets the sleep time for each job.
OPTIMAL_SLEEP_TIME = 2
NONOPTIMAL_SLEEP_TIME = 10

# connection names
connections = {}

# dict stores each job and its optimal slave. (Scalable)
#optimal_slave_for_job = {"job_a": "slave_1", "job_b": "slave_2"}

# slave workloads and jobs queue should be locked when accessed
slave_a_workload = 0
slave_b_workload = 0

slave_a_jobs = deque([])
slave_b_jobs = deque([])

client1_messages = deque([])
client2_messages = deque([])


jobs = deque([]) # the jobs queue, entered in random values for the test

# make sure there's error handling so could only be job a or b
def determine_job_time(job_type, slave_type) -> int:
    """Returns the sleeping time based off of slave and job type."""
    job_type = job_type.lower().strip()
    if job_type == "a":
        if slave_type == "slave_a":
            job_time = OPTIMAL_SLEEP_TIME
        else:
            job_time = NONOPTIMAL_SLEEP_TIME
    elif job_type == "b":
        if slave_type == "slave_b":
            job_time = OPTIMAL_SLEEP_TIME
        else:
            job_time = NONOPTIMAL_SLEEP_TIME
    return job_time

def which_slave(job_type) -> tuple:
    """Decides which slave to give the work to based off workloads. Locks the entire time to
       ensure that the workloads don't change in the interim."""
    global slave_a_workload, slave_b_workload
    slave_a_time = determine_job_time(job_type, "slave_a")
    slave_b_time = determine_job_time(job_type, "slave_b")
    with workload_a_lock:
        with workload_b_lock:
            total_workload_1 = slave_a_workload + slave_a_time
            total_workload_2 = slave_b_workload + slave_b_time
            if total_workload_1 < total_workload_2:
                print(f"CHOSE slave_a: {slave_a_workload} + {slave_a_time} vs {slave_b_workload} + {slave_b_time}")
                slave_a_workload += slave_a_time
                return "slave_a", slave_a_time
            elif total_workload_2 < total_workload_1:
                print(f"CHOSE slave_b: {slave_b_workload} + {slave_b_time} vs {slave_a_workload} + {slave_a_time}")
                slave_b_workload += slave_b_time
                return "slave_b", slave_b_time
            else: # in the case of exact same timing
                slave = random.choice(["slave_a", "slave_b"])
                if slave == "slave_a":
                    print(f"CHOSE {slave}: {slave_a_workload} + {slave_a_time} vs {slave_b_workload} + {slave_b_time}")
                    slave_a_workload += slave_a_time
                    slave_time = slave_a_time
                else:
                    print(f"CHOSE {slave}: {slave_b_workload} + {slave_b_time} vs {slave_a_workload} + {slave_a_time}")
                    slave_b_workload += slave_b_time
                    slave_time = slave_b_time
                return slave, slave_time


def job_complete(time, slave) -> None:
    """Called when slave sends a completion method - removes job from the workload
       with the lock."""
    global slave_a_workload, slave_b_workload
    if slave == "slave_a":
        with workload_a_lock:
            slave_a_workload -= time
    else:
        with workload_b_lock:
            slave_b_workload -= time

def constant_job_handling():
    """the thread which is always checking the queue, even if it's currently empty, for jobs, determines which slave to send to and updates the
       queue and workloads."""
    while True:
        if not jobs: # if empty, spin
            continue
        with job_queue_lock:
            curr_job_type, curr_job_ID, client = jobs.popleft()
        slave, time = which_slave(curr_job_type)
        if slave == "slave_a": # adds to queue
            print(f"SENDING job to slave_a, job type: {curr_job_type}, job ID {curr_job_ID}")
            slave_a_jobs.append((curr_job_type, curr_job_ID, time, client))

        else:
            print(f"SENDING job to slave_b, job type: {curr_job_type}, job ID {curr_job_ID}")
            slave_b_jobs.append((curr_job_type, curr_job_ID, time, client))



def client_sender(connection):
    """Listens on a loop for messages on its queue and sends to correct client."""
    client = connections[connection]
    if client == "client_1":
        listen_to = client1_messages
    else:
        listen_to = client2_messages
    while True:
        if not listen_to: # spin if no jobs completed
            continue
        message = listen_to.popleft()
        if message == "disconnected":
            break
        try:
            connection.sendall((message + "\n").encode())
            print(f"SENT message: {message} to {client}")
        except OSError:
            break



def client_receiver(client_connection, reader):
    """Receives jobs from client in loop, appends job to queue. If client disconnects, sends
       message."""
    client = connections[client_connection]
    if client == "client_1":
        send = client1_messages
    else:
        send = client2_messages

    try:
        for line in reader:
            if not line.strip():
                continue
            if line.strip() == "disconnected":
                break
            job_type, job_id = json.loads(line)
            print(f"\nRECEIVED Job type {job_type}, Job ID {job_id} from {client}")
            if not isinstance(job_type, str):
                continue
            job_type = job_type.strip().lower()
            job_id = int(job_id)
            if job_type != "a" and job_type != "b":
                print(f"incorrect job type received from {client}, discarding")
            elif not (isinstance(job_id, int)):
                print(f"Job ID is not an int, discarding. (From {client})")
            else:
                jobs.append((job_type, job_id, client))

    except (OSError, json.JSONDecodeError) as e:
        print(f"{client} receiver error: {e}")

    finally:
        print(f"{client} disconnected")
        send.append("disconnected")


def slave_receiver(slave_type, reader):
    """Loops and waits for completion messages from specified slave. Adds done messages to
       correct queue. No lock required since client just needs to know it was done, not order critical ."""
    for line in reader:
        if not line.strip():
            continue
        statement, job_Id, time, client = json.loads(line) # will send job type, job ID, client tuple
        print(f"\nJOB COMPLETED: {slave_type} completed job {job_Id} from {client}")
        job_complete(time, slave_type)
        if client == "client_1":
            client1_messages.append(statement)
        else:
            client2_messages.append(statement)


def slave_sender(slave_connection, slave_type):
    """Spins if correct jobs queue is empty, otherwise pops off and sends job
    to correct slave."""
    while True:
        if slave_type == "slave_a":
            if not slave_a_jobs:
                continue
            else:
                job = slave_a_jobs.popleft()
        elif slave_type == "slave_b":
            if not slave_b_jobs:
                continue
            else:
                job = slave_b_jobs.popleft()
        else:
            print("unknown slave type sent")
            continue
        to_send = (json.dumps(job) + "\n").encode()
        slave_connection.sendall(to_send)

def start_and_join(my_thread1, my_thread2):
    """Appends each thread to the list and starts them - helper for identify_connection."""
    my_thread1.start()
    my_thread2.start()
    my_thread1.join()
    my_thread2.join()

def identify_connection(connection):
    """Once the listener receives a new connection, this function redirects and starts the proper thread.
       Once a thread is initialized, its connection continues to be dealt with in its proper thread."""
    with connection:
        reader = connection.makefile("r", encoding="utf-8")
        message = reader.readline().strip()
        if message == "client_1":
            print("Client 1 connected")
            client1_receiver = threading.Thread(target = client_receiver, args=(connection, reader))
            client1_sender = threading.Thread(target= client_sender, args=(connection, ))
            connections[connection] = "client_1"
            start_and_join(client1_receiver, client1_sender)

        elif message == "client_2":
            print("Client 2 connected")
            client2_receiver = threading.Thread(target=client_receiver, args=(connection, reader))
            client2_sender = threading.Thread(target=client_sender, args=(connection,))
            connections[connection] = "client_2"
            start_and_join(client2_receiver, client2_sender)

        elif message == "slave_a":
            print("Slave a connected")
            slave_a_receiver = threading.Thread(target=slave_receiver, args=("slave_a", reader))
            slave_a_sender = threading.Thread(target = slave_sender, args= (connection, "slave_a"))
            start_and_join(slave_a_receiver, slave_a_sender)

        elif message == "slave_b":
            print("Slave b connected")
            slave_b_receiver = threading.Thread(target=slave_receiver, args=("slave_b", reader))
            slave_b_sender = threading.Thread(target=slave_sender, args=(connection, "slave_b"))
            start_and_join(slave_b_receiver, slave_b_sender)

        else:
            print("Unknown connection." + message)




def listener():
    """This general listener listens for unprecedented connections. It then starts an identify_connection
       thread to start up a connection with the correct client or slave."""
    #with socket.socket(socket.AF_INET, socket.SOCK_STREAM) as general_listener:
    general_listener = socket.socket(socket.AF_INET, socket.SOCK_STREAM)
    general_listener.setsockopt(socket.SOL_SOCKET, socket.SO_REUSEADDR, 1)
    general_listener.bind(("127.0.0.1", 7070))
    general_listener.listen()

    while True:
        connection, address = general_listener.accept()
        new_receiver = threading.Thread(target = identify_connection, args = (connection,))
        threads.append(new_receiver)
        new_receiver.start()




threads = []
if __name__ == "__main__":
    my_listener = threading.Thread(target=listener, daemon=True)
    my_listener.start()
    calculator = threading.Thread(target=constant_job_handling, daemon=True)
    calculator.start()
    try:
        my_listener.join()
        calculator.join()
    except KeyboardInterrupt:
        print("EXITING master")



