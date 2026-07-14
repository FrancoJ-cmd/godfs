package main

import (
	"bufio"
	"flag"
	"fmt"
	"net"
	"os"
	"sync"
	"time"
)

var (
	logFile *os.File //global logfile
	mu      sync.Mutex
)

// handleConnection handles every incoming connections
func handleConnection(conn net.Conn) {
	defer conn.Close() //defers closign the connection

	scanner := bufio.NewScanner(conn) //creates a new scanner

	for scanner.Scan() { //for every scanned "section"
		line := scanner.Text() //creates a line from the scanned text
		if line == "" {        //if the line is empty it just ignores it
			continue
		}

		mu.Lock() //locks the log mutex

		logFile.WriteString(line)      //writes the line in the global log file
		if line[len(line)-1] != '\n' { //if the last character from the line isn't an end of line / new line then it adds one automatically
			logFile.WriteString("\n")
		}
		logFile.Sync() //syncs the file

		mu.Unlock() //unlocks the mutex
	}
}

func main() {
	port := flag.Int("port", 0, "Port to listen for log connections") //receives its port as a parametter
	flag.Parse()                                                      //parses the flags (parametters)

	if *port == 0 { //if port is invalid
		fmt.Fprintln(os.Stderr, "Must specify --port")
		os.Exit(1)
	}

	var err error                                                                     //creates an error variable
	logFile, err = os.OpenFile("logs.txt", os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644) //opens or creates the global log file
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening logs.txt: %v\n", err)
		os.Exit(1)
	}
	defer logFile.Close() //defers closing the file

	ts := time.Now().Format("2006-01-02 15:04:05")                          //time format
	initMsg := fmt.Sprintf("[%s] LOGNODE: Started on port %d\n", ts, *port) //generates startup message
	logFile.WriteString(initMsg)                                            //writes startup message into log file
	logFile.Sync()                                                          //syncs the file

	addr := fmt.Sprintf(":%d", *port)  //generates it's own address
	ln, err := net.Listen("tcp", addr) //starts listening for TCP connections
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error listening: %v\n", err)
		os.Exit(1)
	}
	defer ln.Close() //defers closing the listener

	for { //infinite loop accepting connections
		conn, err := ln.Accept() //accepts every connection
		if err != nil {
			continue
		}

		go handleConnection(conn) //handles every connection as a go routine
	}
}
