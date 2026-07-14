package main

import (
	"bufio"
	"crypto/rand"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"io"
	"net"
	"os"
	"path/filepath"
	"strconv"
	"strings"
	"time"

	"DFS/utils"
)

// ==================== DATA STRUCTURES ====================

type Request struct { //struct for the incoming requests
	Cmd      string `json:"cmd"`
	Filename string `json:"filename"`
	Block    string `json:"block"`
	Size     int    `json:"size,omitempty"`
}

type Response struct { //struct for the outgoing responses
	Status  string `json:"status"`
	Message string `json:"message"`
	Size    int    `json:"size,omitempty"`
}

type HeartbeatMessage struct { //struct for the heartbeat protocol
	NodeID     string `json:"node_id"`
	NodeName   string `json:"node_name"`
	Timestamp  string `json:"timestamp"`
	BlockCount int    `json:"block_count"`
	Status     string `json:"status"`
}

// ==================== GLOBAL STATE ====================

var (
	nodeID          string   //datanode's ID
	nodeIDPath      string   //path to the file containing the datanode's ID
	name            string   //datanode's name
	datanodeNumber  int      //datanode's number
	logHost         string   //lognode's IP
	logPort         int      //lognode's port
	namenodeHost    string   //namenode's IP
	namenodeHBPort  int      //namenode's heartbeat port
	namenodeRegPort int      //namenode's registration port
	port            int      //datanode's port
	basePath        string   //datanode's base path
	logFile         *os.File //datanode's logfile
)

// ==================== LOGGING ====================

// sendLog "uploads"/sends a new log to the lognode for the global log file
func sendLog(msg string) {
	ts := time.Now().Format("2006-01-02 15:04:05")                       //time format
	line := fmt.Sprintf("[%s] %s: %s\n", ts, strings.ToUpper(name), msg) //create the log line

	//creates a go-routine to deal with the logging so we don't block the process
	go func() {
		//write on local
		if logFile != nil {
			logFile.WriteString(line)
		}

		//send log to lognode
		if logPort != 0 {
			addr := net.JoinHostPort(logHost, fmt.Sprintf("%d", logPort))
			conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
			if err == nil {
				conn.Write([]byte(line)) //sends the line as an array of bytes
				conn.Close()
			}
		}
	}()
}

// ==================== UUID MANAGEMENT ====================

// generateUUID handles generating the datanode's ID
func generateUUID() string {
	b := make([]byte, 16)        //creates a variable to store the ID
	rand.Read(b)                 //generates something random on it
	return hex.EncodeToString(b) //returns it encoded in a string
}

// loadOrCreateNodeID handles checking if the datanode needs to create a new ID or already has one
func loadOrCreateNodeID() string {
	data, err := os.ReadFile(nodeIDPath) //checks if the path to the node's ID is valid
	if err == nil {
		id := strings.TrimSpace(string(data)) //if it is then it reads the existing ID
		if len(id) == 32 {                    //checks if the lenght is valid
			sendLog(fmt.Sprintf("UUID loading: %s...", id[:8]))
			return id //returns it, it already existed
		}
	}

	id := generateUUID()                                               //else it generates one new
	if err := os.WriteFile(nodeIDPath, []byte(id), 0644); err != nil { //tries to save it on the ID file, if it fails
		sendLog(fmt.Sprintf("WARNING: UUID could not be saved: %v", err))
	} else {
		sendLog(fmt.Sprintf("UUID generated: %s...", id[:8]))
	}

	return id
}

// ==================== DIRECTORY DISCOVERY ====================

// findAvailableDatanodeSlot looks for an available "slot" for the datanode
// asking the namenode if the datanode is offline
func findAvailableDatanodeSlot() (int, error) {
	entries, err := os.ReadDir("datanodes") //looks for existing datanodes' folders
	if err != nil {
		if os.IsNotExist(err) { //if the datanodes folder doesn't exist it creates a new one
			os.MkdirAll("datanodes", 0755)
			return 0, nil // 0 means "ask the namenode for a number"
		}
		return 0, err
	}

	existingNumbers := make(map[int]bool) //generates a map for existing numbers
	for _, entry := range entries {       //goes through every "item" inside the "datanodes" folder
		if entry.IsDir() && strings.HasPrefix(entry.Name(), "datanode") { //if the item is a folder and the name starts with "datanode"
			numStr := strings.TrimPrefix(entry.Name(), "datanode") //takes the number after "datanode"
			if num, err := strconv.Atoi(numStr); err == nil {      //converts the string number into an integer
				existingNumbers[num] = true //adds it to the list
			}
		}
	}

	//if there's no folders ask the namenode for a number
	if len(existingNumbers) == 0 {
		return 0, nil
	}

	//ask the namenode if the datanodes from the folders are online
	for num := 1; num <= 100; num++ { //reasonable limit
		if !existingNumbers[num] { //if the number is not valid then continue
			continue
		}

		datanodeName := fmt.Sprintf("datanode%d", num) //if the folder exists we generate the datanode's name
		if !isDatanodeOnline(datanodeName) {           //if the datanode is not online we replace it
			sendLog(fmt.Sprintf("Detected %s OFFLINE, replacing it", datanodeName))
			return num, nil
		}
	}

	//every local datanode is online, ask the namenode for a number
	return 0, nil
}

// isDatanodeOnline asks the namenode if a specific datanode is online
func isDatanodeOnline(datanodeName string) bool {
	if namenodeHost == "" || namenodeRegPort == 0 { //if the the datanode name is empty or there is no registry port then it fails
		return false
	}

	addr := net.JoinHostPort(namenodeHost, fmt.Sprintf("%d", namenodeRegPort)) //creates the address for the registry
	conn, err := net.DialTimeout("tcp", addr, 2*time.Second)                   //stablishes a connection with a timeout of 2 seconds as a precaution
	if err != nil {
		return false
	}
	defer conn.Close() //defers closing the connection

	query := map[string]string{ //generates the query for the registry
		"cmd":  "check_status",
		"name": datanodeName,
	}

	conn.SetWriteDeadline(time.Now().Add(1 * time.Second))      //sets a deadline of 1 second for sending the message
	if err := json.NewEncoder(conn).Encode(query); err != nil { //sends the message
		return false
	}

	conn.SetReadDeadline(time.Now().Add(1 * time.Second))       //sets a deadline of 1 second for reading the response
	var resp map[string]string                                  //creates the struct for the response
	if err := json.NewDecoder(conn).Decode(&resp); err != nil { //decodes the message
		return false
	}

	return resp["status"] == "online" //returns if the status of the datanode is online or not (boolean)
}

// ==================== DIRECTORY SETUP ====================

// ensureDirs handles the checking of the working directories
func ensureDirs() {
	var err error                                     //creates an error variable
	datanodeNumber, err = findAvailableDatanodeSlot() //looks for an available datanode "slot" (number)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error finding available slots: %v\n", err)
		os.Exit(1)
	}

	if datanodeNumber > 0 { //if there is an open slot
		name = fmt.Sprintf("datanode%d", datanodeNumber) //replaces an offline node so we take its name
		basePath = filepath.Join("datanodes", name)      //and folder
		sendLog(fmt.Sprintf("Replacing the datanode: %s", name))
	} else { //otherwise the number will be assigned by the namenode so it creates a temporal folder
		basePath = filepath.Join("datanodes", "temp_pending")
		os.MkdirAll(basePath, 0755)
	}

	blocksPath := filepath.Join(basePath, "blocks")     //it needs the blocks subfolder
	nodeIDPath = filepath.Join(basePath, "node_id.txt") //and the ID file

	if err := os.MkdirAll(blocksPath, 0755); err != nil { //tries creating the blocks subfolder
		fmt.Fprintf(os.Stderr, "Error creating directories: %v\n", err)
		os.Exit(1)
	}

	logPath := filepath.Join(basePath, "datanode.log") //also it's own local logs
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening log: %v\n", err)
		os.Exit(1)
	}
	logFile = f //registers the logfile

	nodeID = loadOrCreateNodeID() //generates the ID
}

// ==================== BLOCK COUNTING ====================

// countBlocks handles counting the ammount of blocks in the datanode
func countBlocks() int {
	count := 0                                      //starts the count in 0
	blocksPath := filepath.Join(basePath, "blocks") //generates the path to the blocks subfolder

	filepath.Walk(blocksPath, func(path string, info os.FileInfo, err error) error { //help function that goes through the whole blocks folder
		if err != nil {
			return nil
		}
		if !info.IsDir() && strings.HasSuffix(info.Name(), ".blck") { //if the file is not a folder and has the suffix .blck (it's a block) then we increase the counter
			count++
		}
		return nil
	})

	return count
}

// ==================== REGISTRATION ====================

// registerWithNamenode handles the datanode's registration with the namenode
func registerWithNamenode() (string, int, error) {
	localIP, err := utils.GetLocalIP() //get's the datanode's localIP
	if err != nil {
		localIP = "127.0.0.1"
	}

	reg := map[string]interface{}{ //struct for the registration
		"node_id": nodeID,
		"address": localIP,
		"port":    port,
	}

	//if we already have a name we can suggest it to the namenode
	if datanodeNumber > 0 {
		reg["suggested_name"] = fmt.Sprintf("datanode%d", datanodeNumber) //we add the field of suggested_name to the struct
	}

	for attempt := 1; attempt <= 3; attempt++ { //we attempt the registration 3 times max
		if attempt > 1 { //if this is not the first try we log it
			sendLog(fmt.Sprintf("Reattempting registry %d/3...", attempt))
			time.Sleep(time.Duration(attempt) * time.Second)
		}

		addr := net.JoinHostPort(namenodeHost, fmt.Sprintf("%d", namenodeRegPort)) //generates the registry's address
		conn, err := net.DialTimeout("tcp", addr, 3*time.Second)                   //stablishes connection
		if err != nil {
			if attempt == 3 {
				return "", 0, fmt.Errorf("connection failed 3 times: %w", err)
			}
			continue
		}
		defer conn.Close() //defers closign the connection

		conn.SetWriteDeadline(time.Now().Add(2 * time.Second))    //sets a deadline for writting (2 seconds)
		if err := json.NewEncoder(conn).Encode(reg); err != nil { //encodes the registration request
			if attempt == 3 {
				return "", 0, fmt.Errorf("registration sending failed: %w", err)
			}
			continue
		}

		conn.SetReadDeadline(time.Now().Add(2 * time.Second))       //sets a deadline for reading the answer (2 seconds)
		var resp map[string]interface{}                             //creates a response struct
		if err := json.NewDecoder(conn).Decode(&resp); err != nil { //decodes the response
			if attempt == 3 {
				return "", 0, fmt.Errorf("reception confirmation failed: %w", err)
			}
			continue
		}

		if resp["status"] != "ok" { //checks that the response status is "ok"
			return "", 0, fmt.Errorf("registration rejected: %s", resp["message"])
		}

		assignedName := resp["assigned_name"].(string)           //extracts the name designated by the namenode
		assignedNumber := int(resp["assigned_number"].(float64)) //and the number

		sendLog(fmt.Sprintf("✓ Successfully registered as %s with namenode in %s", assignedName, namenodeHost)) //logs it
		return assignedName, assignedNumber, nil
	}

	return "", 0, fmt.Errorf("registration failed after 3 attempts")
}

// finalizeSetup finishes setting the datanode up
func finalizeSetup(assignedName string, assignedNumber int) error {
	//if it already had the right name it just uses that folder
	if name == assignedName {
		return nil
	}

	//otherwise it has to change the temp folder's name
	oldPath := basePath
	newPath := filepath.Join("datanodes", assignedName)

	if err := os.Rename(oldPath, newPath); err != nil { //tries to rename the folder
		return fmt.Errorf("error renaming the directory: %v", err)
	}

	//updates the global variables
	name = assignedName
	datanodeNumber = assignedNumber
	basePath = newPath
	nodeIDPath = filepath.Join(basePath, "node_id.txt")

	//re-open log file in the new location
	if logFile != nil {
		logFile.Close() //if it had one open it closes it
	}

	logPath := filepath.Join(basePath, fmt.Sprintf("%s.log", name))           //creates the new path
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644) //tries to open it
	if err != nil {
		return fmt.Errorf("error opening the new log: %v", err)
	}
	logFile = f //updates the variable

	sendLog(fmt.Sprintf("Renamed folder to %s", assignedName))
	return nil
}

// ==================== HEARTBEAT ====================

// sendHeartbeat handles sending the heartbeat singal to the namenode
func sendHeartbeat() {
	time.Sleep(2 * time.Second) //sleeps 2 seconds

	for { //infinite loop
		hb := HeartbeatMessage{ //creates a struct for the heartbeat query
			NodeID:     nodeID,
			NodeName:   name,
			Timestamp:  time.Now().Format(time.RFC3339),
			BlockCount: countBlocks(),
			Status:     "online",
		}

		addr := net.JoinHostPort(namenodeHost, fmt.Sprintf("%d", namenodeHBPort)) //builds the heartbeat port's address
		conn, err := net.DialTimeout("tcp", addr, 1*time.Second)                  //stablishes a connection
		if err != nil {
			sendLog(fmt.Sprintf("Heartbeat could not be sent: %v", err))
			time.Sleep(3 * time.Second) //sleeps 3 seconds
			continue
		}

		enc := json.NewEncoder(conn)            //creates a new enconder
		if err := enc.Encode(&hb); err != nil { //tries to encode the message
			sendLog(fmt.Sprintf("Error encoding heartbeat: %v", err))
		}

		conn.Close()                //closes the connection
		time.Sleep(3 * time.Second) //sleeps 3 seconds
	}
}

// ==================== REQUEST HANDLING ====================

// handleConnection handles the requests from the client
func handleConnection(conn net.Conn) {
	defer conn.Close() //defers closing the connection

	dec := json.NewDecoder(conn) //creates a decoder for the connection
	enc := json.NewEncoder(conn) //creates an encoder for the connection

	var req Request                          //creates a request
	if err := dec.Decode(&req); err != nil { //decodes the incoming message
		sendLog(fmt.Sprintf("Error decoding petition: %v", err))
		return
	}

	switch req.Cmd { //possible commands
	case "store":
		handleStore(conn, enc, req)
	case "read":
		handleRead(conn, enc, req)
	case "delete":
		handleDelete(enc, req)
	default: //if it's not something we recognize
		enc.Encode(Response{Status: "error", Message: "Unknown command"})
	}
}

// handleStore handles the store command from the client
func handleStore(conn net.Conn, enc *json.Encoder, req Request) {
	fileDir := filepath.Join(basePath, "blocks", req.Filename) //creates the path to the target file's folder

	if err := os.MkdirAll(fileDir, 0755); err != nil { //opens or creates the folder
		sendLog(fmt.Sprintf("Error creating the directory: %v", err))
		enc.Encode(Response{Status: "error", Message: "Error creating the directory"})
		return
	}

	blockPath := filepath.Join(fileDir, req.Block+".blck") //creates the path to the .blck file corresponding to the block sent
	sendLog(fmt.Sprintf("Storing %s/%s (%d bytes)", req.Filename, req.Block, req.Size))

	if err := enc.Encode(Response{Status: "ok", Message: "Ready to receive"}); err != nil { //encodes ACK
		sendLog(fmt.Sprintf("Error sending ACK: %v", err))
		return
	}

	f, err := os.Create(blockPath) //creates the file for the block
	if err != nil {
		sendLog(fmt.Sprintf("Error creating file: %v", err))
		return
	}
	defer f.Close()

	written, err := io.CopyN(f, conn, int64(req.Size)) //reads the bytes told by the client (contents of the block)
	if err != nil && err != io.EOF {
		sendLog(fmt.Sprintf("Error writing on file: %v", err))
		return
	}

	sendLog(fmt.Sprintf("Block %s/%s stored (%d bytes)", req.Filename, req.Block, written))
}

// handleRead handles the "read" command from the client
func handleRead(conn net.Conn, enc *json.Encoder, req Request) {
	fileDir := filepath.Join(basePath, "blocks", req.Filename) //creates the path to the target file's folder
	blockPath := filepath.Join(fileDir, req.Block+".blck")     //creates the path to the .blck corresponding to the block on the target file's folder

	data, err := os.ReadFile(blockPath) //tries to read the file
	if err != nil {
		sendLog(fmt.Sprintf("Error reading file %s/%s: %v", req.Filename, req.Block, err))
		enc.Encode(Response{Status: "error", Message: "Block not found"})
		return
	}

	resp := Response{ //generates response
		Status:  "ok",
		Message: "Block found",
		Size:    len(data),
	}

	jsonBytes, err := json.Marshal(resp) //encodes / serializes the response
	if err != nil {
		sendLog(fmt.Sprintf("Error serializing response: %v", err))
		return
	}

	if _, err := conn.Write(jsonBytes); err != nil { //sends the response
		sendLog(fmt.Sprintf("Error sending JSON response: %v", err))
		return
	}
	if _, err := conn.Write([]byte("\n")); err != nil { //writes an end of line / new line
		sendLog(fmt.Sprintf("Error sending newline / endOfLine: %v", err))
		return
	}

	if _, err := conn.Write(data); err != nil { //writes the actual data
		sendLog(fmt.Sprintf("Error sending data: %v", err))
		return
	}

	sendLog(fmt.Sprintf("Block %s/%s sent (%d bytes)", req.Filename, req.Block, len(data)))
}

// handleDelete physically removes an entire file folder from the datanode's storage
func handleDelete(enc *json.Encoder, req Request) {
	fileDir := filepath.Join(basePath, "blocks", req.Filename) //creates the path to the target file's folder

	//check if the file directory exists
	if _, err := os.Stat(fileDir); os.IsNotExist(err) { //if the directory doesn't exist
		sendLog(fmt.Sprintf("DELETE: %s doesn't exist (already deleted or never stored here)", req.Filename))
		enc.Encode(Response{Status: "ok", Message: "File already deleted or doesn't exist"})
		return //ok anyway since the end result is the same (file is gone)
	}

	//remove the entire directory and all its contents (.blck files)
	//os.RemoveAll deletes the folder recursively, including all blocks inside
	if err := os.RemoveAll(fileDir); err != nil { //tries to delete the whole folder
		sendLog(fmt.Sprintf("Error deleting %s: %v", req.Filename, err))
		enc.Encode(Response{Status: "error", Message: "Failed to delete file"})
		return
	}

	sendLog(fmt.Sprintf("✓ Deleted %s physically from disk", req.Filename))  //logs the successful deletion
	enc.Encode(Response{Status: "ok", Message: "File deleted successfully"}) //sends confirmation to namenode
}

// ==================== MAIN ====================

func main() {

	localIP, err := utils.GetLocalIP() //gets datanode's local IP
	if err != nil {
		fmt.Fprintf(os.Stderr, "Failed to detect local IP: %v\n", err)
		os.Exit(1)
	}

	port, err = utils.FindFreePort(7000, 7999) //finds a free port for the datanode
	if err != nil {
		fmt.Fprintf(os.Stderr, "No free port available: %v\n", err)
		os.Exit(1)
	}

	reader := bufio.NewReader(os.Stdin) //creates a new reader

	if namenodeHost == "" || namenodeHBPort == 0 { //asks the user for the namenode's address
		fmt.Print("⚙️  Enter Namenode address (IP:port): ")
		namenodeAddr, _ := reader.ReadString('\n')
		namenodeAddr = strings.TrimSpace(namenodeAddr)

		namenodeHost, _, err = utils.ParseAddress(namenodeAddr)
		for err != nil {
			fmt.Fprintf(os.Stderr, "Invalid namenode address: %v\n", err)
			fmt.Print("⚙️  Enter Namenode address (IP:port): ")
			namenodeAddr, _ := reader.ReadString('\n')
			namenodeAddr = strings.TrimSpace(namenodeAddr)
			namenodeHost, _, err = utils.ParseAddress(namenodeAddr)
		}

		fmt.Print("⚙️  Enter Namenode Heartbeat address (IP:port): ") //same with the heartbeat port
		namenodeHAddr, _ := reader.ReadString('\n')
		namenodeHAddr = strings.TrimSpace(namenodeHAddr)

		_, namenodeHBPort, err = utils.ParseAddress(namenodeHAddr)
		for err != nil {
			fmt.Fprintf(os.Stderr, "Invalid namenode heartbeat address: %v\n", err)
			fmt.Print("⚙️  Enter Namenode Heartbeat address (IP:port): ")
			namenodeHAddr, _ := reader.ReadString('\n')
			namenodeHAddr = strings.TrimSpace(namenodeHAddr)
			_, namenodeHBPort, err = utils.ParseAddress(namenodeHAddr)
		}

		fmt.Print("⚙️  Enter Namenode Register address (IP:port): ") //and registry port
		namenodeRAddr, _ := reader.ReadString('\n')
		namenodeRAddr = strings.TrimSpace(namenodeRAddr)

		_, namenodeRegPort, err = utils.ParseAddress(namenodeRAddr)
		for err != nil {
			fmt.Fprintf(os.Stderr, "Invalid namenode register address: %v\n", err)
			fmt.Print("⚙️  Enter Namenode Register address (IP:port): ")
			namenodeRAddr, _ := reader.ReadString('\n')
			namenodeRAddr = strings.TrimSpace(namenodeRAddr)
			_, namenodeRegPort, err = utils.ParseAddress(namenodeRAddr)
		}
	}

	if logHost == "" || logPort == 0 { //it asks for the lognode's address
		fmt.Print("⚙️  Enter Lognode address (IP:port, or press Enter to skip): ")
		lognodeAddr, _ := reader.ReadString('\n')
		lognodeAddr = strings.TrimSpace(lognodeAddr)

		if lognodeAddr != "" {
			logHost, logPort, err = utils.ParseAddress(lognodeAddr)
			if err != nil {
				fmt.Fprintf(os.Stderr, "Invalid lognode address: %v\n", err)
				logPort = 0
			}
		}
	}

	ensureDirs() //checks the directories

	fmt.Println("🔗 Connecting to cluster...")

	assignedName, assignedNumber, err := registerWithNamenode() //it registers with the namenode
	if err != nil {
		sendLog(fmt.Sprintf("⚠️  Registration failed: %v", err))
		fmt.Fprintf(os.Stderr, "⚠️  Warning: Could not register with namenode: %v\n", err)
		os.Exit(1)
	}

	//renames the folder in case it's necessary
	if err := finalizeSetup(assignedName, assignedNumber); err != nil {
		fmt.Fprintf(os.Stderr, "Error finalizing setup: %v\n", err)
		os.Exit(1)
	}

	//interface
	fmt.Println("✓ Registered with namenode successfully")

	fmt.Println("╔═══════════════════════════════════════════╗")
	fmt.Printf("║  DATANODE: %-27s           ║\n", strings.ToUpper(name))
	fmt.Println("╠═══════════════════════════════════════════╣")
	fmt.Printf("║  Local IP:  %-29s ║\n", localIP)
	fmt.Printf("║  Port:      %-29d ║\n", port)
	fmt.Println("╚═══════════════════════════════════════════╝")
	fmt.Println()
	fmt.Println("📋 SHARE THIS ADDRESS WITH CLIENTS:")
	fmt.Printf("   %s:%d\n\n", localIP, port)

	//logging
	sendLog(fmt.Sprintf("Starting as %s on port %d", name, port))
	sendLog(fmt.Sprintf("Node ID: %s", nodeID))

	ln, err := net.Listen("tcp", fmt.Sprintf(":%d", port)) //creates a listener
	if err != nil {
		sendLog(fmt.Sprintf("Error listening: %v", err))
		os.Exit(1)
	}
	defer ln.Close() //defers closing the listener

	fmt.Printf("DATANODE:%d\n", port)
	fmt.Println("✓ Ready to receive connections")
	sendLog("Ready to receive connections")

	go sendHeartbeat() //sending heartbeats becomes a go routine to not block this main process

	for { //enters an infinite loop
		conn, err := ln.Accept() //accepts any incoming connections
		if err != nil {
			sendLog(fmt.Sprintf("Error accepting connection: %v", err))
			continue
		}

		go handleConnection(conn) //handles said connection through a go routine
	}
}
