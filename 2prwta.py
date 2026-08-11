import simpy

env = simpy.Environment()

class Host:
    def __init__(self, env, name):
        self.env = env
        self.name = name

    def send_packet(self, destination, packet_size, bandwidth, propagation_delay):
        transmission_delay = packet_size / bandwidth  
        yield self.env.timeout(transmission_delay + propagation_delay)
        print(f'{self.name} sends packet to {destination.name} at {env.now}')
        return self.env.now  #επιστρέφει τον χρόνο αποστολής του πακέτου

    def receive_packet(self, source, propagation_delay):
        yield self.env.timeout(propagation_delay)  #χρειάζεται για να γίνει generator
        print(f'{self.name} receives packet from {source.name} at {env.now}')
        return self.env.now  #επιστρέφει τον χρόνο λήψης του πακέτου

class Router:
    def __init__(self, env, name, bandwidth, propagation_delay):
        self.env = env
        self.name = name
        self.bandwidth = bandwidth  #σε bytes/sec
        self.propagation_delay = propagation_delay  #sec
    
    def forward_packet(self, packet_size, source, destination):
        transmission_delay = packet_size / self.bandwidth
        yield self.env.timeout(transmission_delay + self.propagation_delay)
        print(f'{self.name} forwards packet from {source.name} to {destination.name} at {env.now}')

source_host = Host(env, 'Source Host')
destination_host = Host(env, 'Destination Host')
router = Router(env, 'Router', bandwidth=10**6 / 8, propagation_delay=0.005)

def network_process(env, num_packets):
    packet_size = 500  # bytes
    bandwidth = 10**6 / 8  # bytes/sec
    propagation_delay = 0.005  # sec

    for i in range(num_packets):
        send_time = yield env.process(source_host.send_packet(router, packet_size, bandwidth, propagation_delay))
        yield env.process(router.forward_packet(packet_size, source_host, destination_host))
        receive_time = yield env.process(destination_host.receive_packet(router, propagation_delay))
        print(f'End to end delay for packet {i + 1}: {receive_time - send_time} seconds')

env.process(network_process(env, num_packets=5))
env.run()