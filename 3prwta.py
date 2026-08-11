import simpy

env = simpy.Environment()

class Host:
    def __init__(self, env, name):
        self.env = env
        self.name = name

    def send_packet(self, packet_id, packet_size, bandwidth, propagation_delay, router):
        transmission_delay = packet_size / bandwidth #τύπος εκφώνησης
        yield self.env.timeout(transmission_delay) 
        yield self.env.timeout(propagation_delay)  #διάδοση προς τον router
        print(f'{self.name} sends packet {packet_id} to {router.name} at {self.env.now}')
        packet = {'id': packet_id, 'size': packet_size, 'source': self, 'send_time': self.env.now}
        env.process(router.receive_packet(packet, propagation_delay))

    def receive_packet(self, packet, propagation_delay):
        yield self.env.timeout(propagation_delay)
        end_to_end_delay = self.env.now - packet['send_time']
        print(f'{self.name} receives packet {packet["id"]} from {packet["source"].name} at {self.env.now}. End-to-end delay: {end_to_end_delay:.4f} seconds')

class Router:
    def __init__(self, env, name, bandwidth, propagation_delay, queue_limit):
        self.env = env
        self.name = name
        self.bandwidth = bandwidth
        self.propagation_delay = propagation_delay
        self.queue_limit = queue_limit
        self.queue = simpy.Store(env, capacity=queue_limit)
        self.packets_dropped = 0
        self.processing = False

    def receive_packet(self, packet, propagation_delay):
        yield self.env.timeout(propagation_delay)  
        if len(self.queue.items) + (1 if self.processing else 0) < self.queue_limit:
            self.queue.put(packet)
            print(f'{self.name} adds packet {packet["id"]} to queue at {self.env.now}')
            if not self.processing:
                self.processing = True
                self.env.process(self.forward_packets())
        else:
            self.packets_dropped += 1
            print(f'{self.name} drops packet {packet["id"]} from {packet["source"].name} at {self.env.now} (queue full)')

    def forward_packets(self):
        while True:
            packet = yield self.queue.get()
            transmission_delay = packet['size'] / self.bandwidth
            yield self.env.timeout(transmission_delay)
            yield self.env.timeout(self.propagation_delay)
            print(f'{self.name} forwards packet {packet["id"]} from {packet["source"].name} to Destination Host at {self.env.now}')
            self.env.process(destination_host.receive_packet(packet, self.propagation_delay))
            if len(self.queue.items) == 0:
                self.processing = False
                break

source_host = Host(env, 'Source Host')
destination_host = Host(env, 'Destination Host')
router = Router(env, 'Router', bandwidth=10**6 / 8, propagation_delay=0.005, queue_limit=10)

def network_process(env, num_packets):
    packet_size = 500  #bytes
    bandwidth = 10**6 / 8  #bytes/sec
    propagation_delay = 0.005  #sec
    inter_arrival_time = 0.002  #sec

    for i in range(num_packets):
        env.process(source_host.send_packet(i + 1, packet_size, bandwidth, propagation_delay, router))
        yield env.timeout(inter_arrival_time)

env.process(network_process(env, num_packets=20))
env.run()

print(f'\nTotal packets dropped by the router: {router.packets_dropped}')