import simpy
import matplotlib.pyplot as plt # type: ignore
import random
random.seed(42)

env = simpy.Environment()

#μετρικές
end_to_end_delays = []
throughput = []
queue_sizes = []  
dropped_packets = 0
total_packets = 0
drop_times = []  
throughput_over_time = []  
all_packet_sizes = []  

#αριθμός ροών για την λειτουργία του RR
num_flows = 3

class Host:
    def __init__(self, env, name):
        self.env = env
        self.name = name

    def send_packet(self, packet_id, packet_size, bandwidth, propagation_delay, router):
        global total_packets
        total_packets += 1
        transmission_delay = packet_size / bandwidth
        yield self.env.timeout(transmission_delay)  
        yield self.env.timeout(propagation_delay)  #διάδοση προς τον router
        print(f'{self.name} sends packet {packet_id} (size: {packet_size} bytes) to {router.name} at {self.env.now}')
        #πρίζουμε ροή με βάση το packet_id
        flow_id = (packet_id % num_flows)
        packet = {'id': packet_id, 'size': packet_size, 'source': self, 'send_time': self.env.now, 'flow_id': flow_id}
        yield self.env.process(router.receive_packet(packet)) 

    def receive_packet(self, packet, propagation_delay):
        yield self.env.timeout(propagation_delay)
        end_to_end_delay = self.env.now - packet['send_time']
        end_to_end_delays.append(end_to_end_delay)
        print(f'{self.name} receives packet {packet["id"]} from {packet["source"].name} at {self.env.now}. End-to-end delay: {end_to_end_delay:.4f} seconds')

class Router:
    def __init__(self, env, name, bandwidth, propagation_delay, queue_limit, processing_delay=0.002):
        self.env = env
        self.name = name
        self.bandwidth = bandwidth
        self.propagation_delay = propagation_delay
        self.queue_limit = queue_limit
        self.processing_delay = processing_delay
        
        #δημιουργούμε πολλαπλές ουρές, μία για κάθε ροή
        self.queues = [simpy.Store(env, capacity=queue_limit) for _ in range(num_flows)]
        
        self.packets_dropped = 0
        self.processing = False
        
        #δείχνει ποια ροή εξυπηρετείται αυτή τη στιγμή
        self.current_flow = 0

    def receive_packet(self, packet):
        yield self.env.timeout(self.processing_delay) 
        global dropped_packets
        
        total_in_queues = sum(len(q.items) for q in self.queues) + (1 if self.processing else 0)
        
        if total_in_queues < self.queue_limit:
            #βάζουμε το πακέτο στην ουρά της ροής που του αντιστοιχεί
            flow_id = packet['flow_id']
            yield self.queues[flow_id].put(packet)
            
            #καταγραφή μεγέθους ουράς συνολικά
            total_queue_length = sum(len(q.items) for q in self.queues)
            queue_sizes.append((self.env.now, total_queue_length))
            
            print(f'{self.name} adds packet {packet["id"]} (flow {flow_id}) to queue at {self.env.now}')
            if not self.processing:
                self.processing = True
                self.env.process(self.forward_packets())
        else:
            self.packets_dropped += 1
            dropped_packets += 1
            drop_times.append(self.env.now)  #καταγραφή χρόνου απόρριψης
            print(f'{self.name} drops packet {packet["id"]} from {packet["source"].name} at {self.env.now} (queue full)')

    def forward_packets(self):
        while True:
            #προσπαθούμε να πάρουμε πακέτο από την τρέχουσα ροή
            #αν δεν έχει πάμε στην επόμενη 
            found_packet = False
            for _ in range(num_flows):
                flow_id = self.current_flow
                if len(self.queues[flow_id].items) > 0:
                    #παίρνουμε το πρώτο πακέτο από αυτή τη ροή (FIFO)
                    packet = yield self.queues[flow_id].get()
                    found_packet = True
                    #καταγράφουμε ξανά το μέγεθος ουράς
                    total_queue_length = sum(len(q.items) for q in self.queues)
                    queue_sizes.append((self.env.now, total_queue_length))
                    
                    transmission_delay = packet['size'] / self.bandwidth
                    yield self.env.timeout(transmission_delay)
                    yield self.env.timeout(self.propagation_delay)
                    throughput.append(packet['size'] * 8)  #μετατροπή σε bits
                    throughput_over_time.append((self.env.now, sum(throughput) / self.env.now))
                    print(f'{self.name} forwards packet {packet["id"]} (flow {flow_id}) from {packet["source"].name} to Destination Host at {self.env.now}')
                    self.env.process(destination_host.receive_packet(packet, self.propagation_delay))
                    
                    #πάμε στην επόμενη ροή για το επόμενο πακέτο
                    self.current_flow = (self.current_flow + 1) % num_flows
                    break
                else:
                    #αν η τρέχουσα ροή είναι άδεια πάμε στην επόμενη.
                    self.current_flow = (self.current_flow + 1) % num_flows
            
            #αν δεν βρήκαμε κανένα πακέτο σε όλες τις ροές, σημαίνει ότι όλες οι ουρές είναι άδειες.
            if not found_packet:
                self.processing = False
                break

source_host = Host(env, 'Source Host')
destination_host = Host(env, 'Destination Host')
router = Router(env, 'Router', bandwidth=10**6 / 8, propagation_delay=0.005, queue_limit=10, processing_delay=0.002)

def network_process(env, num_packets):
    bandwidth = 10**6 / 8  #bytes/sec
    propagation_delay = 0.005  #sec
    inter_arrival_time = 0.002 #sec

    for i in range(num_packets):
        #τυχαίο μέγεθος πακέτου μεταξύ ... και ...
        packet_size = random.randint(200, 5000)
        all_packet_sizes.append(packet_size)  #αποθήκευση μεγέθους πακέτου
        env.process(source_host.send_packet(i + 1, packet_size, bandwidth, propagation_delay, router))
        yield env.timeout(inter_arrival_time)

env.process(network_process(env, num_packets=20))
env.run()

#υπολογισμός Packet Loss Rate
packet_loss_rate = (dropped_packets / total_packets) * 100

#ξεχωρίζουμε χρόνο και μεγέθος ουράς
if queue_sizes:
    queue_times, queue_lengths = zip(*queue_sizes)

    #γράφημα για το μέγεθος της ουράς
    plt.figure()
    plt.plot(queue_times, queue_lengths, marker='o', label='Μέγεθος Ουράς')
    plt.xlabel('Χρόνος(sec)')
    plt.ylabel('Μέγεθος Ουράς(πακέτα)')
    plt.title('Χρονική Εξέλιξη Μεγέθους Ουράς (Round Robin)')
    plt.legend()
    plt.show()

#υπολογισμός συνολικών χαμένων πακέτων
cumulative_drops = []
for t in drop_times:
    if cumulative_drops:
        cumulative_drops.append((t, cumulative_drops[-1][1] + 1))  #προσθήκη στο σύνολο
    else:
        cumulative_drops.append((t, 1))  #πρώτο χαμένο πακέτο

if cumulative_drops:
    #ξεχωρίζουμε χρόνο και αριθμό χαμένων πακέτων
    times, drops = zip(*cumulative_drops)

    #γράφημα για τα χαμένα πακέτα
    plt.figure()
    plt.plot(times, drops, marker='o', label='Χαμένα Πακέτα')
    plt.xlabel('Χρόνος(sec)')
    plt.ylabel('Συνολικά Χαμένα Πακέτα')
    plt.title('Χρονική Εξέλιξη Χαμένων Πακέτων')
    plt.legend()
    plt.show()

if end_to_end_delays:
    #γράφημα End-to-end delay 
    plt.figure()
    plt.plot(range(len(end_to_end_delays)), end_to_end_delays, label='End-to-End Delay')
    plt.xlabel('Πακέτα')
    plt.ylabel('Καθυστέρηση(sec)')
    plt.title('End-to-End Delay ανά πακέτο')
    plt.legend()
    plt.show()

if throughput_over_time:
    #ξεχωρίζουμε χρόνο και τιμές throughput
    throughput_times, throughput_values = zip(*throughput_over_time)

    #γράφημα throughput
    plt.figure()
    plt.plot(throughput_times, throughput_values, marker='o', label='Throughput')
    plt.xlabel('Χρόνος(sec)')
    plt.ylabel('Throughput (bits/sec)')
    plt.title('Χρονική Εξέλιξη Throughput')
    plt.legend()
    plt.show()

print(f"Total Packets: {total_packets}")
print(f"Dropped Packets: {dropped_packets}")
print(f"Packet Loss Rate: {packet_loss_rate:.2f}%")
if env.now > 0:
    print(f"Total Throughput: {sum(throughput) / (env.now):.2f} bits/sec")