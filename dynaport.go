package dynaport

import (
	"fmt"
	"math/rand"
	"net"
	"strconv"
	"sync"
	"time"
)

const (
	lowPort  = 10000
	maxPorts = 65535
	// Ports are searched in contiguous blocks
	// so we can hold onto a small,predictable slice of the user port range,
	// instead of scanning 55k ports.
	blockSize = 1024
	// Blocks of ports to request at max
	maxBlocks = 16
	attempts  = 10
)

var (
	// Cursor over the current block of ports
	port int
	// Sentinel port - determine the contiguous block of ports
	firstPort int
	// Ensure a piece of code is executed only once
	once   sync.Once
	mu     sync.Mutex
	lnLock sync.Mutex
	// Work as our sentinel listener.
	// It being open means other processes can grab the first port of the contiguous block of ports
	lockLn net.Listener
)

func Get(n int) []int {
	ports, err := GetWithErr(n)
	if err != nil {
		panic(err)
	}
	return ports
}

func GetWithErr(n int) (ports []int, err error) {
	mu.Lock()
	defer mu.Unlock()

	// We can only return blockSize-1 ports because the first port in the block
	// is held by lockLn as a sentinel listener.
	if n > blockSize-1 {
		return nil, fmt.Errorf("dynaport: block size is too small for ports request")
	}

	once.Do(initialize)

	for len(ports) < n {
		port++

		if port < firstPort+1 || port >= firstPort+blockSize {
			// Reserve the first port (firstPort) for the sentinel listener.
			port = firstPort + 1
		}

		// Get temp listener to prove port is available
		ln, err := listen(port)
		if err != nil {
			continue
		}

		// Release it to bind to returned port
		ln.Close()

		ports = append(ports, port)

	}

	return ports, nil
}

func GetS(n int) []string {
	ports, err := GetSWithErr(n)
	if err != nil {
		panic(err)
	}
	return ports
}

func GetSWithErr(n int) ([]string, error) {
	ports, err := GetWithErr(n)
	if err != nil {
		return nil, err
	}
	var portsStr []string
	for _, port := range ports {
		portsStr = append(portsStr, strconv.Itoa(port))
	}
	return portsStr, nil
}

// Initialize the sentinel port and listener
func initialize() {
	if lowPort+maxBlocks*blockSize > maxPorts {
		panic("dynaport: block size is too big or too many blocks requested")
	}
	r := rand.New(rand.NewSource(time.Now().UnixNano()))
	var err error
	for i := 0; i < attempts; i++ {
		block := int(r.Int31n(int32(maxBlocks)))
		firstPort = lowPort + block*blockSize
		lockLn, err = listen(firstPort)
		if err != nil {
			continue
		}
		return
	}
	panic("dynaport: cannot allocate port block")
}

func listen(port int) (*net.TCPListener, error) {
	return net.ListenTCP("tcp", &net.TCPAddr{IP: net.ParseIP("127.0.0.1"), Port: port})
}
