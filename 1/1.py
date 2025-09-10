""" 
This script is solution to question 1 of the assignment. 
Parallelised BFS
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
    V, E = input_list
    V_list = list(range(V))
    edges = []
    for i in range(E):
        input_string = input_lines.pop(0)
        input_list = input_string.split()
        input_list = list(map(int, input_list))
        edges.append(input_list)
    # starting positions
    k = int(input_lines.pop(0))
    k_values = []
    if k != 0:
        k_string = input_lines.pop(0)
        k_values = list(map(int, k_string.split()))

    # exit node
    R = int(input_lines.pop(0))

    # blocked chambers
    L = int(input_lines.pop(0))
    if L == 0:
        blocked_chambers = []
    else:
        l_string = input_lines.pop(0)
        blocked_chambers = list(map(int, l_string.split()))

    # invert the graph
    for edge in edges:
        # not bidirectional
        if edge[2] != 1:
            edge[1], edge[0] = edge[0], edge[1]

    # split bidirectional edges into two unidirectional edges
    temp_edges = []
    for edge in edges:
        if edge[2] == 1:
            temp_edges.append([edge[1], edge[0]])
            temp_edges.append([edge[0], edge[1]])
        else:
            temp_edges.append(edge[:2])
    edges = temp_edges

    
    # remove the blocked chambers and their edges
    for chamber in blocked_chambers:
        V_list.remove(chamber)
    temp_edges = []
    for edge in edges:
        if edge[0] not in blocked_chambers and edge[1] not in blocked_chambers:
            temp_edges.append(edge)
    edges = temp_edges

    # make a dictionary of the vertices and and the neighbours of each vertex
    # vertices which are blocked are not included
    neighbours = {}
    # initialise the neighbours dictionary for the available vertices
    for vertex in V_list:
        neighbours[vertex] = []
    for edge in edges:
        if edge[0] in neighbours:
            neighbours[edge[0]].append(edge[1])
        else:
            neighbours[edge[0]] = [edge[1]]

    # print(neighbours)

    # print(V, V_list, E, edges, k, k_values, R, L, blocked_chambers)
    
    # k values are now target nodes and R is the starting node
    # V_list contains the vertices which are not blocked
    # V is the total number of vertices including the blocked ones
    data = {
        "V": V,
        "V_list": V_list,
        "E": E,
        "neighbours": neighbours,
        "k": k,
        "k_values": k_values,
        "R": R
    }
    return data

# process the arguments - input from a file and output to a file
input_file = sys.argv[-2]
output_file = sys.argv[-1]

comm = MPI.COMM_WORLD  # communicator object
my_rank = comm.Get_rank()
p = comm.Get_size()  # number of processes

if my_rank == 0:
    data = get_input(input_file)
    comm.bcast(data, root=0)
else:
    data = comm.bcast(None, root=0)

# print("Rank: ", my_rank)
# print(data)
V, V_list_wo_blocked, E, neighbours, k, k_values, R = data.values()

distances = [float("inf") for _ in range(V)]
FS = []
level = 1

# divide the vertices among the processes
V_len = len(V_list_wo_blocked)
num_vertices_per_process = [V_len // p for _ in range(p)]
for i in range(V_len % p):
    num_vertices_per_process[i] += 1

# print("Rank: ", my_rank, "Num vertices: ", num_vertices_per_process)

start_vertex = 0
for i in range(my_rank):
    start_vertex += num_vertices_per_process[i]
end_vertex = start_vertex + num_vertices_per_process[my_rank]

V_list = V_list_wo_blocked[start_vertex:end_vertex]

distances[R] = 0

if R in V_list:
    FS.append(R)

# print("Rank: ", my_rank)
# print(FS)

# BFS algorithm
while True:
    # NS contains vertex, distance pairs
    NS = []
    for u in FS:
        for v in neighbours[u]:
            if distances[v] == float("inf"):
                NS.append(v)
                distances[v] = level
    all_NS = comm.allgather(NS)

    # FS = union of all NS
    all_FS = []
    for ns in all_NS:
        all_FS += ns

    # print("Rank: ", my_rank)
    # print(FS)

    for v in all_FS:
        distances[v] = level

    FS = [v for v in all_FS if v in V_list]

    if not all_FS:
        break

    level += 1

    # if my_rank == 0:
    #     print("Level: ", level)

# print the distances
if my_rank == 0:
    for vertex in k_values:
        if distances[vertex] == float("inf"):
            # print(-1, end=" ")
            # write to the output file
            with open(output_file, 'a') as f:
                f.write("-1 ")
        else:
            # print(distances[vertex], end=" ")
            # write to the output file
            with open(output_file, 'a') as f:
                f.write(str(distances[vertex]) + " ")
    # print()
    # write to the output file
    with open(output_file, 'a') as f:
        f.write("\n")

