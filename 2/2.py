""" 
This script is solution to question 2 of the assignment. Bob and Bouncing Balls
Basic idea is to parallelise the simulation using MPI by dividing the grid into equal parts and assigning each part to a process.
Each process will simulate the movement of the balls in the assigned part of the grid and 
coommunicate with other processes when balls cross the boundary of the assigned part.
"""

from mpi4py import MPI
import sys

def get_input(input_file):

    # read the input from a file line by line
    input_lines = []
    with open(input_file, 'r') as f:
        input_lines = f.readlines()

    input_string = input_lines.pop(0)
    input_list = input_string.split()
    input_list = list(map(int, input_list))
    # number of rows, number of columns, number of balls, number of time steps
    N, M, K, T = input_list
    # print(N, M, K, T)
    positions = []
    for i in range(K):
        input_string = input_lines.pop(0)
        input_list = input_string.split()
        input_list = list(map(str, input_list))
        input_list[:-1] = list(map(int, input_list[:-1]))
        input_list.append(i)
        positions.append(input_list)
    # print(positions)

    data = {'N': N, 'M': M, 'K': K, 'T': T, 'positions': positions}
    return data

def direction_90(direction):
    # 90 degree right rotation
    if direction == 'L':
        return 'U'
    elif direction == 'R':
        return 'D'
    elif direction == 'U':
        return 'R'
    elif direction == 'D':
        return 'L'
    
def direction_opp(direction):
    # opposite direction
    if direction == 'L':
        return 'R'
    elif direction == 'R':
        return 'L'
    elif direction == 'U':
        return 'D'
    elif direction == 'D':
        return 'U'
    
def handle_two_ball_collision(positions, balls):
    ball1, ball2 = balls
    positions.remove(ball1)
    positions.remove(ball2)
    ball1[2] = direction_90(ball1[2])
    ball2[2] = direction_90(ball2[2])
    positions.append(ball1)
    positions.append(ball2)

def handle_four_ball_collision(positions, balls):
    for ball in balls:
        positions.remove(ball)
    for ball in balls:
        ball[2] = direction_opp(ball[2])
        positions.append(ball)

def handle_collisions(positions, same_positions_dict):
    for key, balls in same_positions_dict.items():
        if len(balls) == 2:
            handle_two_ball_collision(positions, balls)
        elif len(balls) == 4:
            handle_four_ball_collision(positions, balls)


# main

input_file = sys.argv[-2]
output_file = sys.argv[-1]

comm = MPI.COMM_WORLD   # communicator object
my_rank = comm.Get_rank()
# print("My rank: ", my_rank)
p = comm.Get_size()    # number of processes
# print("Number of processes: ", p)
N, M, K, T, positions = None, None, None, None, None
if my_rank == 0:
    data = get_input(input_file)
    N, M, K, T, positions = data['N'], data['M'], data['K'], data['T'], data['positions']
    comm.bcast(data, root=0)
else:
    data = comm.bcast(None, root=0)
    N, M, K, T, positions = data['N'], data['M'], data['K'], data['T'], data['positions']

# divide the grid into parts(row wise) and assign each part to a process
num_rows_per_process = [N // p for _ in range(p)]
for i in range(N % p):
    num_rows_per_process[i] += 1

if N < p:
    p = N

start_row = 0
for i in range(my_rank):
    start_row += num_rows_per_process[i]
end_row = start_row + num_rows_per_process[my_rank]

# print(f'Rank {my_rank}: {start_row} {end_row}')

# filter the balls that are in the assigned to this process
positions = [pos for pos in positions if start_row <= pos[0] < end_row]

for i in range(T):
    # handle N < p case
    if my_rank >= p:
        continue
    # simulate the movement of the balls
    balls_going_up = []
    balls_going_down = []
    temp_positions = []
    for pos in positions:
        x, y, direction, ball_id = pos
        if direction == 'L':
            y = (y - 1) % M
            temp_positions.append([x, y, direction, ball_id])
        elif direction == 'R':
            y = (y + 1) % M
            temp_positions.append([x, y, direction, ball_id])
        elif direction == 'U':
            x_temp = (x - 1) % N
            # ball stays in the same part
            if start_row <= x_temp < end_row:
                x = x_temp
                temp_positions.append([x, y, direction, ball_id])
            # ball goes to the upper part
            else:
                x = x_temp
                balls_going_up.append([x, y, direction, ball_id])
        elif direction == 'D':
            x_temp = (x + 1) % N
            # ball stays in the same part
            if start_row <= x_temp < end_row:
                x = x_temp
                temp_positions.append([x, y, direction, ball_id])
            # ball goes to the lower part
            else:
                x = x_temp
                balls_going_down.append([x, y, direction, ball_id])

    positions = temp_positions
    
    upper_process_rank = (my_rank - 1) % p
    lower_process_rank = (my_rank + 1) % p
    # send balls going out to the neighbouring processes
    comm.isend(balls_going_up, dest=upper_process_rank)
    comm.isend(balls_going_down, dest=lower_process_rank)
    # receive balls coming in from the neighbouring processes
    balls_going_down = comm.recv(source=lower_process_rank)
    balls_going_up = comm.recv(source=upper_process_rank)
    # add incoming balls to the current process
    positions.extend(balls_going_up)
    positions.extend(balls_going_down)

    # find places where there are multiple balls
    same_positions_dict = {}
    for pos in positions:
        x, y, direction, ball_id = pos
        if (x, y) in same_positions_dict:
            same_positions_dict[(x, y)].append(pos)
        else:
            same_positions_dict[(x, y)] = [pos]

    handle_collisions(positions, same_positions_dict)

# send the final positions to process 0 and print the final positions
if my_rank != 0:
    comm.send(positions, dest=0)

if my_rank == 0:
    for i in range(1, p):
        positions.extend(comm.recv(source=i))
    positions.sort(key=lambda x: x[3])
    for pos in positions:
        # print(pos[0], pos[1], pos[2])
        with open(output_file, 'a') as f:
            f.write(f'{pos[0]} {pos[1]} {pos[2]}\n')

