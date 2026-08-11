import simpy
import matplotlib.pyplot as plt # type: ignore

#μετρικές 
end_to_end_delays = []
throughput = []
queue_sizes = []
dropped_packets = 0
total_packets = 0
drop_times = []
throughput_over_time = []

#inter_arrival_time των hosts
inter_arrival_time = 0.002

class Host:
    def __init__(self, env, name):
        self.env = env
        self.name = name

    def send_packet(self, packet_id, packet_size, bandwidth, propagation_delay, next_hop, destination):
        global total_packets
        total_packets += 1
        transmission_delay = packet_size / bandwidth
        yield self.env.timeout(transmission_delay)
        yield self.env.timeout(propagation_delay)

        #δημιουργία ονόματος πακέτων
        packet_name = f"{packet_id}.{self.name[-1].upper()}"

        packet = {
            'id': packet_name,
            'size': packet_size,
            'source': self,
            'send_time': self.env.now,
            'destination': destination
        }
        print(f'{self.name} sends packet {packet["id"]} to {next_hop.name} at {self.env.now:.6f}')

        yield self.env.process(next_hop.receive_packet(packet))

    def receive_packet(self, packet):
        yield self.env.timeout(0)  #χρειάζεται για να είναι generator function
        end_to_end_delay = self.env.now - packet['send_time']
        end_to_end_delays.append(end_to_end_delay)
        print(f'{self.name} receives packet {packet["id"]} from {packet["source"].name} at {self.env.now:.6f}. End-to-end delay: {end_to_end_delay:.6f}s')

class Router:
    def __init__(self, env, name, bandwidth, propagation_delay, queue_limit=10, processing_delay=0.002):
        self.env = env
        self.name = name
        self.bandwidth = bandwidth
        self.propagation_delay = propagation_delay
        self.queue_limit = queue_limit
        self.queue = simpy.Store(env, capacity=queue_limit)
        self.packets_dropped = 0
        self.processing = False
        self.processing_delay = processing_delay
        self.routing_table = {}
        self.next_available_time = 0.001  #χρόνος πριν την προσθήκη του επόμενου πακέτου στην ουρά

    def set_routing(self, routing_table):
        self.routing_table = routing_table

    def receive_packet(self, packet):
        global dropped_packets
        yield self.env.timeout(self.processing_delay)

        if len(self.queue.items) < self.queue_limit:
            #αν ο τρέχων χρόνος < next_available_time, περιμένουμε
            if self.env.now < self.next_available_time:
                wait_time = self.next_available_time - self.env.now
                yield self.env.timeout(wait_time)
            
            #τώρα είμαστε στον σωστό χρόνο για να προσθέσουμε το πακέτο
            yield self.queue.put(packet)
            queue_sizes.append((self.env.now, len(self.queue.items)))
            print(f'{self.name} adds packet {packet["id"]} to queue at {self.env.now:.6f}')

            if not self.processing:
                self.processing = True
                self.env.process(self.forward_packets())
        else:
            self.packets_dropped += 1
            dropped_packets += 1
            drop_times.append(self.env.now)
            print(f'{self.name} drops packet {packet["id"]} from {packet["source"].name} at {self.env.now:.6f} (queue full)')

    def forward_packets(self):
        while True:
            packet = yield self.queue.get()
            queue_sizes.append((self.env.now, len(self.queue.items)))

            transmission_delay = packet['size'] / self.bandwidth
            yield self.env.timeout(transmission_delay)
            yield self.env.timeout(self.propagation_delay)

            next_hop = self.route(packet['destination'])

            throughput.append(packet['size'] * 8)  #bits
            if self.env.now > 0:
                throughput_over_time.append((self.env.now, sum(throughput) / self.env.now))

            if next_hop:
                print(f'{self.name} forwards packet {packet["id"]} from {packet["source"].name} towards {packet["destination"]} at {self.env.now:.6f}')
                yield self.env.process(next_hop.receive_packet(packet))
            else:
                print(f'{self.name}: No route found for {packet["destination"]}, dropping packet {packet["id"]}')

            if len(self.queue.items) == 0:
                self.processing = False
                break

    def route(self, destination):
        return self.routing_table.get(destination, None)


env = simpy.Environment()

hostA = Host(env, 'hostA')
hostB = Host(env, 'hostB')
hostC = Host(env, 'hostC')
hostD = Host(env, 'hostD')

router0 = Router(env, 'router0', bandwidth=10**6/8, propagation_delay=0.005, queue_limit=10, processing_delay=0.002)
router1 = Router(env, 'router1', bandwidth=10**6/8, propagation_delay=0.005, queue_limit=10, processing_delay=0.002)

#ρυθμίσεις Δικτύου
router0.set_routing({
    'hostC': router1,
    'hostD': router1
})

router1.set_routing({
    'hostC': hostC,
    'hostD': hostD
})

def network_process(env, num_packets):
    packet_size = 500
    bandwidth = 10**6 / 8
    propagation_delay = 0.005

    for i in range(num_packets):
        #hostA στέλνει προς hostC
        env.process(hostA.send_packet(i+1, packet_size, bandwidth, propagation_delay, router0, 'hostC'))
        #hostB στέλνει προς hostD
        env.process(hostB.send_packet(i+1, packet_size, bandwidth, propagation_delay, router0, 'hostD'))
        yield env.timeout(inter_arrival_time)

env.process(network_process(env, num_packets=10))
env.run()

#υπολογισμός μετρικών 
packet_loss_rate = (dropped_packets / total_packets) * 100 if total_packets > 0 else 0
sim_time = env.now if env.now > 0 else 1e-9
total_throughput = (sum(throughput) / sim_time) if sim_time > 0 else 0

#ξεχωρίζουμε χρόνο και μέγεθος ουράς
queue_times, queue_lengths = zip(*queue_sizes)

#γράφημα για το μέγεθος ουράς
plt.figure()
plt.plot(queue_times, queue_lengths, marker='o', label='Μέγεθος Ουράς')
plt.xlabel('Χρόνος(sec)')
plt.ylabel('Μέγεθος Ουράς(πακέτα)')
plt.title('Χρονική Εξέλιξη Μεγέθους Ουράς')
plt.legend()
plt.show()

#υπολογισμός συνολικών χαμένων πακέτων
cumulative_drops = []
for t in drop_times:
    if cumulative_drops:
        cumulative_drops.append((t, cumulative_drops[-1][1] + 1))  #προσθήκη στο σύνολο
    else:
        cumulative_drops.append((t, 1))  #πρώτο χαμένο πακέτο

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

#ξεχωρίζουμε χρόνο και τιμές throughput
throughput_times, throughput_values = zip(*throughput_over_time)

#γράφημα end-to-end-delay
plt.figure()
plt.plot(range(len(end_to_end_delays)), end_to_end_delays, label='End-to-End Delay')
plt.xlabel('Πακέτα')
plt.ylabel('Καθυστέρηση(sec)')
plt.title('End-to-End Delay ανά πακέτο')
plt.legend()
plt.show()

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
print(f"Total Throughput: {total_throughput:.2f} bits/sec")