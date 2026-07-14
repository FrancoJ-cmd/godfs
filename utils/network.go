package utils

import (
	"fmt"
	"net"
	"strings"
)

// FindFreePort searches for a free TCP port in the specified range
// this is necessary because the system starts multiple processes (lognode, namenode, datanodes)
// and each one needs its own port without collisions
func FindFreePort(start, end int) (int, error) {
	//iterate through the port range one by one
	for port := start; port <= end; port++ {
		addr := fmt.Sprintf(":%d", port)

		//try to Listen on the port
		//if it fails, it means the port is occupied
		ln, err := net.Listen("tcp", addr)

		if err == nil {
			//port is free! Close it immediately
			ln.Close()
			return port, nil
		}
		//if err != nil, port is busy, continue to next
	}

	//if we get here, no free port was found in the entire range
	return 0, fmt.Errorf("no free port found between %d and %d", start, end)
}

// GetLocalIP detects the primary non-loopback IP address of this machine
// prioritizes 192.168.x.x addresses (local network) over VPN/virtual adapters
func GetLocalIP() (string, error) {
	//get all network interfaces
	addrs, err := net.InterfaceAddrs()
	if err != nil {
		return "", fmt.Errorf("failed to get network interfaces: %w", err)
	}

	var fallbackIP string

	//look for the first non-loopback IPv4 address
	//priority: 192.168.x.x > 10.x.x.x > others
	for _, addr := range addrs {
		//type assert to get the IP network
		if ipNet, ok := addr.(*net.IPNet); ok {
			//skip loopback addresses (127.0.0.1)
			if !ipNet.IP.IsLoopback() {
				//we want IPv4 addresses only
				if ipv4 := ipNet.IP.To4(); ipv4 != nil {
					ipStr := ipv4.String()

					//priority 1: 192.168.x.x (local network)
					if strings.HasPrefix(ipStr, "192.168.") {
						return ipStr, nil
					}

					//priority 2: 10.x.x.x (private network)
					if strings.HasPrefix(ipStr, "10.") && fallbackIP == "" {
						fallbackIP = ipStr
					}

					//priority 3: Any other non-VPN IP
					if fallbackIP == "" && !strings.HasPrefix(ipStr, "25.") && !strings.HasPrefix(ipStr, "26.") {
						fallbackIP = ipStr
					}
				}
			}
		}
	}

	//if we found any IP (even if not 192.168.x.x)
	if fallbackIP != "" {
		return fallbackIP, nil
	}

	//if no suitable IP was found, return loopback as fallback
	//this can happen in isolated environments or containers
	return "127.0.0.1", nil
}

// ParseAddress validates and parses an address in "IP:port" format
// returns the IP and port separately, or an error if invalid
func ParseAddress(addr string) (string, int, error) {
	parts := strings.Split(addr, ":") //separates the address by the : (IP:port)
	if len(parts) != 2 {              //if after separating we don't have TWO parts then either the IP or port are missing
		return "", 0, fmt.Errorf("invalid address format, expected IP:port")
	}

	//we get the IP and port by triming the spaces in the parts
	ip := strings.TrimSpace(parts[0])
	portStr := strings.TrimSpace(parts[1])

	//validates the IP
	if net.ParseIP(ip) == nil {
		return "", 0, fmt.Errorf("invalid IP address: %s", ip)
	}

	//parses the port
	var port int //creates a port variable
	if _, err := fmt.Sscanf(portStr, "%d", &port); err != nil {
		return "", 0, fmt.Errorf("invalid port: %s", portStr)
	}

	if port < 1 || port > 65535 { //checks that the port is in the correct range
		return "", 0, fmt.Errorf("port out of range (1-65535): %d", port)
	}

	return ip, port, nil
}
