package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"net"
	"os"
	"path/filepath"
	"sort"
	"strconv"
	"strings"
	"sync"
	"time"

	"DFS/utils"
)

// ==================== DATA STRUCTURES ====================

type FileMetadata struct { //struct that represents the metadata of a file
	NumBlocks int                 `json:"numBlocks"`
	Replicas  int                 `json:"replicas"`
	Blocks    map[string][]string `json:"blocks"`
}

type Metadata struct { //struct that represents the metadata file which is made out of file metadatas
	mu    sync.RWMutex
	Files map[string]FileMetadata
}

type DatanodeInfo struct { //struct with all the info about a datanode
	NodeID     string    `json:"node_id"`
	Name       string    `json:"name"`
	Status     string    `json:"status"`
	Address    string    `json:"address"`
	LastSeen   time.Time `json:"lastSeen"`
	BlockCount int       `json:"blockCount"`
	Port       int       `json:"port"`
}

type DatanodeRegistry struct { //struct that represents the DatanodeRegistry file which is made out of datanode info
	Nodes map[string]*DatanodeInfo `json:"nodes"`
}

type SystemConfig struct { //struct that represents the system configuration
	NumDatanodes int `json:"numDatanodes"`
	BlockSize    int `json:"blockSize"`
	Replicas     int `json:"replicas"`
}

// ==================== GLOBAL VARIABLES ====================

var (
	logHost          string //IP of the lognode
	logPort          int    //port of the lognode
	namenodePort     int    //port where this namenode is hosted
	heartbeatPort    int    //port for hearing datanode's heartbeats
	registrationPort int    //node where the datanodes register

	meta         = &Metadata{Files: make(map[string]FileMetadata)}      //metadata file
	metadataDir  = "namenode/data"                                      //metadata file directory
	metadataPath = filepath.Join(metadataDir, "metadata.json")          //metadata path
	registryPath = filepath.Join(metadataDir, "datanode_registry.json") //datanode registry path
	logFile      *os.File                                               //local logfile

	datanodes     = make(map[string]*DatanodeInfo) //datanodes info
	datanodeNames []string                         //datanode names array
	datanodeLock  sync.RWMutex                     //datanode mutex

	nextDatanodeNumber int        = 1 //global datanodes counter
	numberLock         sync.Mutex     //mutex to modify the nextDatanodeNumber
)

// ==================== LOGGING ====================

// sendLog "uploads"/sends a new log to the lognode for the global logfile
func sendLog(msg string) {
	ts := time.Now().Format("2006-01-02 15:04:05")      //time format
	line := fmt.Sprintf("[%s] NAMENODE: %s\n", ts, msg) //create the log line

	//creates a go-routine to deal with the logging so we don't block the process
	go func() {
		//prints the line on CLI
		fmt.Print(line)

		//write on local
		if logFile != nil {
			logFile.WriteString(line)
		}

		//send to lognode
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

// ==================== FILE MANAGEMENT ====================

// ensureDirs handles the verification of directories
func ensureDirs() {
	if err := os.MkdirAll(metadataDir, 0755); err != nil { //checks if the metadata file is valid and can be accessed
		sendLog(fmt.Sprintf("Error creating metadata directory: %v", err))
		os.Exit(1)
	}

	//creates the local logfile
	logPath := filepath.Join(metadataDir, "namenode.log")
	f, err := os.OpenFile(logPath, os.O_CREATE|os.O_APPEND|os.O_WRONLY, 0644)
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error opening namenode.log: %v\n", err)
		os.Exit(1)
	}
	logFile = f //sets the logfile variable
}

// ==================== METADATA ====================

// loadMetadata handles the loading of the metadata.json file
func loadMetadata() {
	ensureDirs() //validates the directories

	f, err := os.Open(metadataPath) //tries to open the metadata file
	if err != nil {
		if os.IsNotExist(err) {
			sendLog("metadata.json does not exist, creating new one") //if it can't and it doesn't exist so it creates it
			saveMetadata()
			return
		}
		sendLog(fmt.Sprintf("Error opening metadata: %v", err)) //if it can't but it exists then it fails
		return
	}
	defer f.Close() //defers closing the file

	var files map[string]FileMetadata                         //creates the struct for all the info of the files in the metadata file
	if err := json.NewDecoder(f).Decode(&files); err != nil { //decodes the metadata file and loads the info into the struct "files"
		sendLog(fmt.Sprintf("Error decoding metadata: %v", err))
		return
	}

	meta.mu.Lock()     //locks the metadata variable
	meta.Files = files //updates the metadata files
	meta.mu.Unlock()   //releases the metadata variable

	sendLog(fmt.Sprintf("Metadata loaded: %d files", len(files)))
}

// saveMetadata handles the writing of the the local metadata information into metadata.json
func saveMetadata() {
	meta.mu.RLock()         //locks the metadata mutex
	defer meta.mu.RUnlock() //defers the release

	f, err := os.Create(metadataPath) //obtains metadata.json
	if err != nil {
		sendLog(fmt.Sprintf("Error creating metadata.json: %v", err))
		return
	}
	defer f.Close() //defers the closing of the file

	encoder := json.NewEncoder(f)                      //creates a json encoder to the file
	encoder.SetIndent("", "  ")                        //sets the encoder's parameters for formating (pretty-print)
	if err := encoder.Encode(meta.Files); err != nil { //encodes the the metadata variable info into the file in json format
		sendLog(fmt.Sprintf("Error writing metadata: %v", err))
	}
}

// ==================== REGISTRY ====================

// loadRegistry handles the loading of the registry file
func loadRegistry() {
	f, err := os.Open(registryPath) //tries to open the registry file
	if err != nil {
		if os.IsNotExist(err) {
			sendLog("datanode_registry.json does not exist, creating new one") //if it can't and it doesn't exist then it creates a new one
			saveRegistry()
			return
		}
		sendLog(fmt.Sprintf("Error opening registry: %v", err)) //if it can't but it exists then it fails
		return
	}
	defer f.Close() //defers closing the file

	var reg DatanodeRegistry                                //creates a struct for the info in the file
	if err := json.NewDecoder(f).Decode(&reg); err != nil { //decodes the info in the file and dumps it into the struct
		sendLog(fmt.Sprintf("Error decoding registry: %v", err))
		return
	}

	datanodeLock.Lock()                   //locks the datanodes mutex
	for nodeID, info := range reg.Nodes { //for every datanode registered
		info.Status = "offline"     //sets the status to offline (it just launched so we can't assume they are online until we get a heartbeat or registration)
		info.LastSeen = time.Time{} //cleans the stimetamp as this namenode just launched so it has never heard of the datanode (0)
		datanodes[nodeID] = info    //adds it to the local datanodes structure
	}
	datanodeLock.Unlock() //releases the mutex

	sendLog(fmt.Sprintf("Registry loaded: %d datanodes known", len(reg.Nodes))) //logs the event
}

// saveRegistry handles writing the local data into the registry file
func saveRegistry() { //Exact same behaviour as the saveMetadata function
	datanodeLock.RLock()
	defer datanodeLock.RUnlock()

	reg := DatanodeRegistry{Nodes: datanodes}

	f, err := os.Create(registryPath)
	if err != nil {
		sendLog(fmt.Sprintf("Error saving registry: %v", err))
		return
	}
	defer f.Close()

	encoder := json.NewEncoder(f)
	encoder.SetIndent("", "  ")
	encoder.Encode(reg)
}

// saveDatanodeStatus handles the writing of each datanode's status into the datanode_status.json file
func saveDatanodeStatus() {
	//Basicaly the same behaviour as every save function up until now, it just creates the status "struct" with all the data in the function
	datanodeLock.RLock()
	defer datanodeLock.RUnlock()

	statusPath := filepath.Join(metadataDir, "datanode_status.json")
	f, err := os.Create(statusPath)
	if err != nil {
		sendLog(fmt.Sprintf("Error saving datanodes status: %v", err))
		return
	}
	defer f.Close()

	status := make(map[string]interface{})
	for _, info := range datanodes {
		status[info.Name] = map[string]interface{}{
			"node_id":    info.NodeID,
			"status":     info.Status,
			"lastSeen":   info.LastSeen.Format(time.RFC3339),
			"address":    info.Address,
			"blockCount": info.BlockCount,
		}
	}

	encoder := json.NewEncoder(f)
	encoder.SetIndent("", "  ")
	encoder.Encode(status)
}

// ==================== MONITORING ====================

// monitorDatanodes handles the active monitoring of all the datanodes status
func monitorDatanodes() {
	ticker := time.NewTicker(5 * time.Second) //creates a ticker of 5 seconds
	defer ticker.Stop()                       //defers stopping the ticker

	for range ticker.C { //every time the ticker triggers (5 seconds)
		now := time.Now() //registers the current time
		changed := false  //sets changed in false

		datanodeLock.Lock()              //locks the datanodes' lock
		for _, info := range datanodes { //for every datanode
			if now.Sub(info.LastSeen) > 15*time.Second { //if it hasn't heard from it in more than 15 seconds
				if info.Status == "online" { //if it was online it set's it offline
					info.Status = "offline"
					changed = true
					sendLog(fmt.Sprintf("⚠️  %s marked as OFFLINE (last heartbeat: %v)",
						info.Name, now.Sub(info.LastSeen)))
				}
			} else { //if the last heartbeat was less than 15 seconds ago
				if info.Status == "offline" { //if the status was "offline" then it comes back online
					info.Status = "online"
					changed = true
					sendLog(fmt.Sprintf("✓ %s came back ONLINE", info.Name))
				}
			}
		}
		datanodeLock.Unlock() //releases the mutex

		if changed { //if any datanode changed then we update the files
			saveRegistry()
			saveDatanodeStatus()
		}
	}
}

// handleHeartbeat wel... it handles the datanodes' heartbeats
func handleHeartbeat(conn net.Conn) {
	defer conn.Close() //defers closing the connection

	var hb struct { //creates a heartbeat struct with all the datanode's info
		NodeID     string `json:"node_id"`
		NodeName   string `json:"node_name"`
		Timestamp  string `json:"timestamp"`
		BlockCount int    `json:"block_count"`
		Status     string `json:"status"`
	}

	if err := json.NewDecoder(conn).Decode(&hb); err != nil { //decodes the info sent by the datanode
		return
	}

	datanodeLock.Lock()                               //locks the datanodes' mutex
	if info, exists := datanodes[hb.NodeID]; exists { //if the datanode exists in the system we update the info with the one we received
		info.LastSeen = time.Now()
		info.BlockCount = hb.BlockCount
		info.Status = "online"
	}
	datanodeLock.Unlock() //releases the mutex
}

// listenHeartbeats handles listening to heartbeats on the designated port
func listenHeartbeats() {
	addr := fmt.Sprintf(":%d", heartbeatPort) //generates the address where it listens for heartbeats
	ln, err := net.Listen("tcp", addr)        //listens into that port
	if err != nil {
		sendLog(fmt.Sprintf("Error listening to heartbeats: %v", err))
		return
	}
	defer ln.Close()

	sendLog(fmt.Sprintf("Listening to heartbeats on port: %d", heartbeatPort)) //logs the action

	for { //then it does this forever
		conn, err := ln.Accept() //if there is a connection
		if err != nil {          //and there is no error
			continue
		}
		go handleHeartbeat(conn) //handles the heartbeat through handleHeartbeat
	}
}

// ==================== REGISTRATION ====================

// getNextDatanodeNumber uses the nexDatanodeNumber to keep track of the number of datanodes for future registrations and keep coherence in the global logs
func getNextDatanodeNumber() int {
	numberLock.Lock()         //locks the number's mutex
	defer numberLock.Unlock() //defers releasing the mutex

	num := nextDatanodeNumber //gets the next number
	nextDatanodeNumber++      //makes the next number the next one as we are about to use the previous value

	//saves the counter in a file for consistenccy in case we have to re-open the namenode
	counterPath := filepath.Join(metadataDir, "datanode_counter.txt")
	os.WriteFile(counterPath, []byte(fmt.Sprintf("%d", nextDatanodeNumber)), 0644)

	return num //returns the number
}

// loadDatanodeCounter handles the loadign of the nextDatanodeNumber in case it's necessary
func loadDatanodeCounter() {
	counterPath := filepath.Join(metadataDir, "datanode_counter.txt") //creates the path to the file that holds the number
	data, err := os.ReadFile(counterPath)                             //reads the file
	if err != nil {
		//if the file doesn't exist we find out the number through our registry
		datanodeLock.RLock() //locks the datanodes' mutex
		maxNum := 0          //variable to keep track
		for _, info := range datanodes {
			//extracts the number of the datanode from the name (datanode5 -> 5)
			if strings.HasPrefix(info.Name, "datanode") {
				numStr := strings.TrimPrefix(info.Name, "datanode")               //trims the datanode part of the name
				if num, err := strconv.Atoi(numStr); err == nil && num > maxNum { //converts the number from string to a number to compare, if it's bigger than the current maxNum then we update
					maxNum = num
				}
			}
		}
		datanodeLock.RUnlock() //releases the mutex

		nextDatanodeNumber = maxNum + 1                                                           //updates the nextDatanodeNumber's value
		sendLog(fmt.Sprintf("Counter initialized in %d (based on registry)", nextDatanodeNumber)) //logs the event
		return
	}

	//if we could read the file then we just use that number
	if num, err := strconv.Atoi(strings.TrimSpace(string(data))); err == nil {
		nextDatanodeNumber = num
		sendLog(fmt.Sprintf("Counter loaded: the next datanode will be #%d", nextDatanodeNumber))
	}
}

// handleDatanodeRegistration hanldes a datanode's registration
func handleDatanodeRegistration(conn net.Conn) {
	defer conn.Close() //defers closing the connection

	var req map[string]interface{}                             //creates the "struct" for the request
	if err := json.NewDecoder(conn).Decode(&req); err != nil { //decodes the message
		sendLog(fmt.Sprintf("Error decoding registration: %v", err))
		return
	}

	if cmd, ok := req["cmd"].(string); ok && cmd == "check_status" { //if it's a status-check query
		name := req["name"].(string)     //gets the datanode's name
		datanodeLock.RLock()             //locks the datanodes' mutex
		status := "offline"              //set a status variable
		for _, info := range datanodes { //we look through our datanodes
			if info.Name == name && info.Status == "online" { //if the requested datanode is there and its status is online
				status = "online" //updates the status variable
				break             //breaks the cicle as it already found the datanode
			}
		}
		datanodeLock.RUnlock() //unlocks

		resp := map[string]string{"status": status} //answers with the status
		json.NewEncoder(conn).Encode(resp)          //encodes the answer
		return
	}

	//normal registration
	nodeID := req["node_id"].(string)
	address := req["address"].(string)
	port := int(req["port"].(float64))

	//the datanode can suggest a name if its using an already existing folder
	suggestedName, hasSuggestion := req["suggested_name"].(string)

	datanodeLock.Lock() //locks the datanodes' mutex

	existing, exists := datanodes[nodeID]          //if the datanode exists it loads its already existing information
	newAddr := fmt.Sprintf("%s:%d", address, port) //generates its new address

	var assignedName string //the name it will be given
	var assignedNumber int  //the number it will be given

	if exists { //if it already exist (reconnection)
		assignedName = existing.Name                           //it'll keep its name
		numStr := strings.TrimPrefix(assignedName, "datanode") //get's the alrady registered number
		assignedNumber, _ = strconv.Atoi(numStr)               //keeps the number too

		oldAddr := existing.Address //updates the address

		//updates the info due to the reconnection
		existing.Address = newAddr
		existing.Port = port
		existing.Status = "online"
		existing.LastSeen = time.Now()

		if oldAddr != newAddr { //if the new address is not the same as the last one
			sendLog(fmt.Sprintf("✓ Datanode reconnected with NEW address: %s (ID: %s..., old: %s, new: %s)",
				assignedName, nodeID[:8], oldAddr, newAddr))

			datanodeLock.Unlock()                     //releases the datanodes' mutex
			updateMetadataAddresses(oldAddr, newAddr) //updates the old adresses with the new one
			datanodeLock.Lock()                       //re-locks the datanodes' mutex
		} else { //if it's the same
			sendLog(fmt.Sprintf("✓ Datanode reconnected: %s (ID: %s..., addr: %s)",
				assignedName, nodeID[:8], newAddr))
		}

	} else if hasSuggestion { //new datanode but it suggests a name
		nameExists := false
		for _, info := range datanodes {
			if info.Name == suggestedName { //verifies if the name exists
				nameExists = true
				if info.Status == "online" { //if it's online then we reject the request as that datanode is already online
					datanodeLock.Unlock()           //unlocks the mutex
					resp := map[string]interface{}{ //generates the response
						"status":  "error",
						"message": fmt.Sprintf("%s is already online", suggestedName),
					}
					json.NewEncoder(conn).Encode(resp) //sends the answer (encodign)
					return
				}
				break
			}
		}

		assignedName = suggestedName //if it's not the case then the datanode is offline so this one can replace it by using its folder, we use the suggested name and number
		numStr := strings.TrimPrefix(assignedName, "datanode")
		assignedNumber, _ = strconv.Atoi(numStr)

		if nameExists { //as we said if the name exists and it's offline then we can replace it
			sendLog(fmt.Sprintf("✓ New datanode taking control of %s (ID: %s..., addr: %s)",
				assignedName, nodeID[:8], newAddr))

			//updates registry
			for oldNodeID, info := range datanodes {
				if info.Name == assignedName {
					delete(datanodes, oldNodeID)
					break
				}
			}
		} else { //otherwise it just registers the datanode as a new one with whatever it sent
			sendLog(fmt.Sprintf("✓ New datanode registered as %s (ID: %s..., addr: %s)",
				assignedName, nodeID[:8], newAddr))
		}

		datanodes[nodeID] = &DatanodeInfo{ //creates the new entry
			NodeID:     nodeID,
			Name:       assignedName,
			Status:     "online",
			Address:    newAddr,
			Port:       port,
			LastSeen:   time.Now(),
			BlockCount: 0,
		}

		datanodeNames = append(datanodeNames, assignedName) //adds it to the list

	} else { //and otherwise then it's a completely new datanode and it automatically assigns everything
		datanodeLock.Unlock()                                    //unlocks the mutex
		assignedNumber = getNextDatanodeNumber()                 //its number is the next one
		assignedName = fmt.Sprintf("datanode%d", assignedNumber) //the name is trivial
		datanodeLock.Lock()                                      //re-locks the mutex

		datanodes[nodeID] = &DatanodeInfo{ //generates the new entry
			NodeID:     nodeID,
			Name:       assignedName,
			Status:     "online",
			Address:    newAddr,
			Port:       port,
			LastSeen:   time.Now(),
			BlockCount: 0,
		}

		datanodeNames = append(datanodeNames, assignedName) //appends it

		sendLog(fmt.Sprintf("✓ NEW datanode registered: %s (ID: %s..., addr: %s)",
			assignedName, nodeID[:8], newAddr)) //logs it
	}

	datanodeLock.Unlock() //unlocks the mutex

	saveRegistry() //updates the registry's file

	//sends the answer with the final name and number
	resp := map[string]interface{}{
		"status":          "ok",
		"message":         "Registered successfully",
		"assigned_name":   assignedName,
		"assigned_number": assignedNumber,
	}
	json.NewEncoder(conn).Encode(resp)
}

// updateMetadataAddresses updates the old address (oldAddr) with the new one (newAddr) in case of a reconnection from a different port
func updateMetadataAddresses(oldAddr, newAddr string) {
	meta.mu.Lock()         //locks the metadata mutex
	defer meta.mu.Unlock() //defers the unlocking

	updated := 0                          //keeps track of how many entries it updated
	filesAffected := make(map[string]int) // filename -> count

	for filename, fileMeta := range meta.Files { //goes through every file checking
		changed := false //tracks if the file changed
		fileUpdates := 0 //tracks ammount of updates in the file

		for blockName, addrs := range fileMeta.Blocks {
			for i, addr := range addrs { //goes through all the addresses of all the blocks of the file
				if addr == oldAddr { //if the current address is the old one
					fileMeta.Blocks[blockName][i] = newAddr //changes it for the new one
					changed = true                          //changed becomes true
					updated++                               // + 1 updates
					fileUpdates++                           // + 1 file updates
				}
			}
		}

		if changed { //if the file changed
			meta.Files[filename] = fileMeta       //we update the metadata
			filesAffected[filename] = fileUpdates //we save the number of file updates of that file
		}
	}

	if updated > 0 { //if there was any update
		sendLog(fmt.Sprintf("📝 Updated %d block addresses on metadata (%s -> %s)",
			updated, oldAddr, newAddr))

		//datailed logs
		for filename, count := range filesAffected {
			sendLog(fmt.Sprintf("   ├─ %s: %d block(s) updated", filename, count))
		}

		saveMetadata() //updates metadata
		sendLog("✓ Metadata saved with new addresses")
	} else {
		sendLog(fmt.Sprintf("ℹ️ There were no blocks found with the old address: %s", oldAddr))
	}
}

// ==================== LOAD BALANCING ====================

// pickDatanodesForBlock pick the least loaded datanodes to upload blocks to based on the current ammount of blocks on them
func pickDatanodesForBlock(blockIndex, replicas int) []string {
	datanodeLock.RLock()         //locks the datanodes' mutex
	defer datanodeLock.RUnlock() //defers the unlocking

	var onlineNodes []*DatanodeInfo  //creates a list of online datanodes only, as considering offline ones for this would be dumb
	for _, info := range datanodes { //goes through every datanode
		if info.Status == "online" { //if it's online
			onlineNodes = append(onlineNodes, info) //it's added to the list
		}
	}

	if len(onlineNodes) < replicas { //if the ammount of online datanodes is less than the ammount of replicas then we adjust the ammount of replicas
		replicas = len(onlineNodes)
	}

	if replicas == 0 { // if the ammount of replicas is 0 then we return an empty list (there can be no blocks anywhere with 0 replicas)
		return []string{}
	}

	sort.Slice(onlineNodes, func(i, j int) bool { //sorts the list by the least ammount of blocks (BlockCount)
		return onlineNodes[i].BlockCount < onlineNodes[j].BlockCount
	})

	var selected []string           //creates a list of selected datanodes
	for r := 0; r < replicas; r++ { //does this as many times as replicas needed (replicas -> redundancy (same block in various datanodes))
		idx := (blockIndex + r) % len(onlineNodes)            //creates the index based on the current replica and the block's index
		selected = append(selected, onlineNodes[idx].Address) //selects the datanode in that index on the online list
	}

	return selected
}

// ==================== CLIENT HANDLING ====================

type Request struct { //the struct the client uses to request from the namenode
	Cmd        string `json:"cmd"`
	Filename   string `json:"filename,omitempty"`
	Blocks     int    `json:"blocks,omitempty"`
	Replicas   int    `json:"replicas,omitempty"`
	ClientHost string `json:"client_host,omitempty"`
	ClientPort int    `json:"client_port,omitempty"`
}

type Response struct { //the struct the namenode uses to answer to the client
	Status  string                 `json:"status"`
	Message string                 `json:"message"`
	Data    map[string]interface{} `json:"data,omitempty"`
}

// deleteFileFromDatanodes tells the datanodes to physically delete a file
func deleteFileFromDatanodes(filename string, blocks map[string][]string) {
	// Create a set of unique datanodes to avoid sending duplicates
	// (same datanode might have multiple blocks of the same file)
	uniqueDatanodes := make(map[string]bool)
	for _, addrs := range blocks { //goes through every block
		for _, addr := range addrs { //goes through every address (replica) of that block
			uniqueDatanodes[addr] = true //adds the address to the set (duplicates are automatically handled)
		}
	}

	// Send deletion command to each unique datanode
	for addr := range uniqueDatanodes { //for every unique datanode address
		go func(address string) { //fires a goroutine to not block the main process
			conn, err := net.DialTimeout("tcp", address, 2*time.Second) //tries to establish a connection
			if err != nil {                                             //if it fails (datanode might be offline)
				sendLog(fmt.Sprintf("Could not contact %s to delete %s", address, filename))
				return //just log and return, offline datanodes will clean up on next sync
			}
			defer conn.Close() //defers closing the connection

			req := map[string]string{ //creates the deletion request
				"cmd":      "delete",
				"filename": filename,
			}

			conn.SetWriteDeadline(time.Now().Add(2 * time.Second))    //sets a deadline for writing (2 seconds)
			if err := json.NewEncoder(conn).Encode(req); err != nil { //encodes and sends the request
				sendLog(fmt.Sprintf("Error sending delete command to %s: %v", address, err))
				return
			}

			// Read confirmation from datanode
			conn.SetReadDeadline(time.Now().Add(2 * time.Second))       //sets a deadline for reading (2 seconds)
			var resp map[string]string                                  //creates the response struct
			if err := json.NewDecoder(conn).Decode(&resp); err == nil { //decodes the response
				if resp["status"] == "ok" { //if the status is ok
					sendLog(fmt.Sprintf("✓ %s physically deleted %s", address, filename)) //logs success
				}
			}
		}(addr) //passes the address to the goroutine
	}
}

// handleClient handles the client's querys
func handleClient(conn net.Conn) {
	defer conn.Close() //defers closing the connection

	//adds a timeout to the connection
	conn.SetDeadline(time.Now().Add(30 * time.Second))

	dec := json.NewDecoder(conn) //creates a decoder for the connection
	enc := json.NewEncoder(conn) //creates a encoder for the connection

	var req Request                          //creates a struct to read the client's request
	if err := dec.Decode(&req); err != nil { //decodes the request
		sendLog(fmt.Sprintf("Error decoding request: %v", err))
		return
	}

	sendLog(fmt.Sprintf("Command recieved: %s (file: %s)", req.Cmd, req.Filename)) //logs it

	//helper function to send responses and error handling
	sendResponse := func(resp Response) bool {
		if err := enc.Encode(resp); err != nil { //if there's an error encoding the response
			sendLog(fmt.Sprintf("ERROR sending response: %v", err)) //it logs it
			return false
		}
		return true
	}

	switch req.Cmd { //possible commands received

	case "ping":
		sendResponse(Response{Status: "ok", Message: "Namenode alive"}) //if it's a ping then the client is checking if the address is right, it answers "ok"

	case "ls": //"ls" command
		meta.mu.RLock()                             //locks metadata mutex
		files := make([]string, 0, len(meta.Files)) //makes a list of filenames
		for fname := range meta.Files {             //goes through every file in the metadata
			files = append(files, fname) //appends the name to the list
		}
		meta.mu.RUnlock() //unlocks the mutex

		resp := Response{ //generates the response
			Status:  "ok",
			Message: fmt.Sprintf("Total: %d files", len(files)),
			Data:    map[string]interface{}{"files": files},
		}
		if sendResponse(resp) {
			sendLog(fmt.Sprintf("List sent: %d files", len(files)))
		}

	case "info": //"info" command
		if req.Filename == "" { //if the filename section is empty
			sendResponse(Response{Status: "error", Message: "filename missing"})
			return
		}

		meta.mu.RLock()                              //locks the  metadata mutex
		fileMeta, exists := meta.Files[req.Filename] //if the file exists in the metadata then we get its info
		meta.mu.RUnlock()                            //unlocks the mutex

		if !exists { //if it doesn't exist
			sendResponse(Response{Status: "error", Message: "file not found"})
			sendLog(fmt.Sprintf("File not found: %s", req.Filename))
			return
		}

		data := map[string]interface{}{ //creates the data to send to the client
			"filename":  req.Filename,
			"numBlocks": fileMeta.NumBlocks,
			"replicas":  fileMeta.Replicas,
			"blocks":    fileMeta.Blocks,
		}
		if sendResponse(Response{Status: "ok", Message: "file's information", Data: data}) {
			sendLog(fmt.Sprintf("Info sent: %s (%d blocks)", req.Filename, fileMeta.NumBlocks))
		}

	case "put": //"put" command
		if req.Filename == "" || req.Blocks == 0 { //if any parameter is missing
			sendResponse(Response{Status: "error", Message: "invalid PUT parameters}"})
			sendLog("Invalid PUT: parameters missing")
			return
		}

		datanodeLock.RLock()             //locks the datanodes' mutex
		onlineCount := 0                 //tracks the ammount of online datanodes
		for _, info := range datanodes { //goes through every datanode
			if info.Status == "online" { //if the datanode is online
				onlineCount++ // +1 online datanode
			}
		}
		datanodeLock.RUnlock() //unlocks the mutex

		if onlineCount == 0 { //if there is no online datanodes
			sendLog("Error: no datanodes online")
			sendResponse(Response{Status: "error", Message: "there's no available datanodes"})
			return
		}

		replicas := req.Replicas
		if replicas > onlineCount { //if the replicas are bigger than the ammount of datanodes online
			replicas = onlineCount //we fix the replica ammount
			sendLog(fmt.Sprintf("Adjusted the replicas from %d to %d (datanodes online)", req.Replicas, replicas))
		}

		assignments := make(map[string][]string) //we generate the assignment list for the blocks
		for i := 0; i < req.Blocks; i++ {        //for every block
			blockName := fmt.Sprintf("block_%03d", i)                   //generates the block's name
			assignments[blockName] = pickDatanodesForBlock(i, replicas) //assigns the datanodes for the block
		}

		meta.mu.Lock()                           //locks the metadata mutex
		meta.Files[req.Filename] = FileMetadata{ //updates the metadata info with the new file
			NumBlocks: req.Blocks,
			Replicas:  replicas,
			Blocks:    assignments,
		}
		meta.mu.Unlock() //unlocks the metadata mutex

		saveMetadata() //updates the metadata file

		resp := Response{ //generates response
			Status:  "ok",
			Message: "Assignments generated",
			Data:    map[string]interface{}{"blocks": assignments},
		}
		if sendResponse(resp) {
			sendLog(fmt.Sprintf("PUT completed: %s (%d blocks, %d replicas)", req.Filename, req.Blocks, replicas))
		}

	case "confirm_put": //"confirm-put" (the client cofirms the put has been successfully performed)
		if sendResponse(Response{Status: "ok", Message: "transaction confirmed"}) {
			sendLog(fmt.Sprintf("PUT confirmed: %s", req.Filename))
		}

	case "get": //"get" command
		if req.Filename == "" { //if there's no filename
			sendResponse(Response{Status: "error", Message: "filename is missing"})
			return
		}

		meta.mu.RLock()                              //locks the metadata mutex
		fileMeta, exists := meta.Files[req.Filename] //if the name exists in the system it loads the info
		meta.mu.RUnlock()                            //unlocks the mutex

		if !exists { //if it doesn't exist
			sendResponse(Response{Status: "error", Message: "file not found"})
			sendLog(fmt.Sprintf("GET: file not found: %s", req.Filename))
			return
		}

		data := map[string]interface{}{ //generates the data to send back to the client
			"filename":  req.Filename,
			"numBlocks": fileMeta.NumBlocks,
			"blocks":    fileMeta.Blocks,
		}

		if sendResponse(Response{Status: "ok", Message: "blocks' addresses", Data: data}) {
			sendLog(fmt.Sprintf("GET: addresses sent for: %s", req.Filename))
		}

	case "rm": //"rm" command
		if req.Filename == "" { //if there's no filename
			sendResponse(Response{Status: "error", Message: "missing filename"})
			return
		}

		meta.mu.Lock()                               //locks the metadata mutex
		fileMeta, exists := meta.Files[req.Filename] //checks if the file exists and gets its metadata
		if !exists {                                 //if it doesn't exist
			meta.mu.Unlock() //unlocks the mutex
			sendResponse(Response{Status: "error", Message: "file not found"})
			sendLog(fmt.Sprintf("RM: file not found: %s", req.Filename))
			return
		}

		//saves block information before deleting from metadata
		//we need this to know which datanodes have copies of the file
		blocks := fileMeta.Blocks
		delete(meta.Files, req.Filename) //deletes the metadata entry for that file
		meta.mu.Unlock()                 //unlocks the mutex

		saveMetadata() //updates the metadata file

		//physically delete from datanodes (asynchronously)
		//this runs in goroutines so we don't wait for all datanodes to respond
		go deleteFileFromDatanodes(req.Filename, blocks)

		if sendResponse(Response{Status: "ok", Message: "file removed"}) {
			sendLog(fmt.Sprintf("RM: %s removed from metadata and datanodes notified", req.Filename))
		}
	case "status": //"status" command
		datanodeLock.RLock()                //locks the datanodes' mutex
		var dnList []map[string]interface{} //creates a datanodes list
		totalOnline := 0                    //tracks the ammount of datanodes online
		for _, info := range datanodes {    //goes through every datanode
			if info.Status == "online" { //if it's online
				totalOnline++ //+1 online datanode
			}

			//fix for last-seen
			lastSeenStr := "never"       //instead of 0 we change the status to "never" as it was never seen since restarting the namenode / system
			if !info.LastSeen.IsZero() { //if the last-seen is not 0
				lastSeenStr = time.Since(info.LastSeen).String() //updates the last-seen for the status to the actual last-seen label
			}

			dnList = append(dnList, map[string]interface{}{ //appends the datanode to the list
				"name":       info.Name,
				"status":     info.Status,
				"address":    info.Address,
				"blockCount": info.BlockCount,
				"lastSeen":   lastSeenStr,
			})
		}
		datanodeLock.RUnlock() //unlocks the mutex

		meta.mu.RLock()                 //locks the metadata mutex
		totalFiles := len(meta.Files)   //ammount of files in the system
		totalBlocks := 0                //tracks the ammount of blocks
		for _, fm := range meta.Files { //updates the ammount of blocks for every file
			totalBlocks += fm.NumBlocks
		}
		meta.mu.RUnlock() //unlocks the mutex

		data := map[string]interface{}{ //generates the data to send to the client
			"datanodes":       dnList,
			"totalDatanodes":  len(datanodes),
			"onlineDatanodes": totalOnline,
			"totalFiles":      totalFiles,
			"totalBlocks":     totalBlocks,
		}

		if sendResponse(Response{Status: "ok", Message: "cluster's status", Data: data}) {
			sendLog("STATUS: info sent")
		}

	case "health": //"health" command
		//basically the same as status but with some extra info, not worth re-explaining
		datanodeLock.RLock()
		var dnList []map[string]interface{}
		totalOnline := 0
		offlineDatanodes := make(map[string]bool)

		for _, info := range datanodes {
			if info.Status == "online" {
				totalOnline++
			} else {
				offlineDatanodes[info.Address] = true
			}
			dnList = append(dnList, map[string]interface{}{
				"name":       info.Name,
				"status":     info.Status,
				"address":    info.Address,
				"blockCount": info.BlockCount,
			})
		}
		datanodeLock.RUnlock()

		meta.mu.RLock()
		fileHealth := make(map[string]interface{})
		overallStatus := "healthy"

		for filename, fileMeta := range meta.Files {
			availableReplicas := 0
			expectedReplicas := fileMeta.Replicas * fileMeta.NumBlocks
			unavailableBlocks := 0

			for _, addrs := range fileMeta.Blocks {
				blockAvailable := 0
				for _, addr := range addrs {
					if !offlineDatanodes[addr] {
						blockAvailable++
					}
				}

				if blockAvailable == 0 {
					unavailableBlocks++
				}
				availableReplicas += blockAvailable
			}

			fileHealth[filename] = map[string]interface{}{
				"available":         availableReplicas,
				"expected":          expectedReplicas,
				"unavailableBlocks": unavailableBlocks,
			}

			if unavailableBlocks > 0 {
				overallStatus = "critical"
			} else if availableReplicas < expectedReplicas {
				overallStatus = "degraded"
			}
		}
		meta.mu.RUnlock()

		if totalOnline == 0 && len(datanodes) > 0 {
			overallStatus = "critical"
		}

		data := map[string]interface{}{
			"datanodes": dnList,
			"files":     fileHealth,
			"overall":   overallStatus,
		}

		sendResponse(Response{Status: "ok", Message: "Health check", Data: data})

	default: //if it's not a considered case
		sendResponse(Response{Status: "error", Message: "unknown command"})
		sendLog(fmt.Sprintf("Command unknown: %s", req.Cmd))
	}
}

// ==================== MAIN ====================

func main() {
	p, err := utils.FindFreePort(6000, 6999) //finds free port for the main purpose
	if err != nil {
		fmt.Fprintf(os.Stderr, "Port not found for namenode: %v\n", err)
		os.Exit(1)
	}
	namenodePort = p //assigns the port

	portheart, err := utils.FindFreePort(namenodePort+1, 6999) //finds free port for the heartbeats
	if err != nil {
		fmt.Fprintf(os.Stderr, "Port not found for recieving heartbeats: %v\n", err)
		os.Exit(1)
	}
	heartbeatPort = portheart //assigns the port

	portreg, err := utils.FindFreePort(heartbeatPort+1, 6999) //finds free port for the registry
	if err != nil {
		fmt.Fprintf(os.Stderr, "Port not found for recieving datanode registrations: %v\n", err)
		os.Exit(1)
	}
	registrationPort = portreg //assigns the port

	ip, err := utils.GetLocalIP() //get's the local IP
	if err != nil {
		fmt.Fprintf(os.Stderr, "Error getting the local IP of the device: %v\n", err)
		os.Exit(1)
	}

	//ask for lognode address
	reader := bufio.NewReader(os.Stdin) //new reader
	fmt.Print("⚙️  Enter Lognode address (IP:port, or press Enter to skip): ")
	lognodeAddr, _ := reader.ReadString('\n')
	lognodeAddr = strings.TrimSpace(lognodeAddr)

	if lognodeAddr != "" {
		var parseErr error
		logHost, logPort, parseErr = utils.ParseAddress(lognodeAddr)
		for parseErr != nil {
			fmt.Fprintf(os.Stderr, "Invalid lognode address: %v\n", parseErr)
			fmt.Print("⚙️  Enter Lognode address (IP:port, or press Enter to skip): ")
			lognodeAddr, _ := reader.ReadString('\n')
			lognodeAddr = strings.TrimSpace(lognodeAddr)
			if lognodeAddr != "" {
				logHost, logPort, parseErr = utils.ParseAddress(lognodeAddr)
			}
		}
	}

	//little interface
	fmt.Println("╔═══════════════════════════════════════════════╗")
	fmt.Printf("║        NAMENODE STARTED                       ║\n")
	fmt.Println("╠═══════════════════════════════════════════════╣")
	fmt.Printf("║ Main Port:         %-22d ║\n", namenodePort)
	fmt.Printf("║ Heartbeat Port:    %-22d ║\n", heartbeatPort)
	fmt.Printf("║ Registration Port: %-22d ║\n", registrationPort)
	fmt.Println("╚═══════════════════════════════════════════════╝")
	fmt.Println()
	fmt.Println("📋 SHARE THESE ADDRESSES WITH OTHER NODES:")
	fmt.Printf("   • Namenode:     %s:%d\n", ip, namenodePort)
	fmt.Printf("   • Heartbeat:    %s:%d\n", ip, heartbeatPort)
	fmt.Printf("   • Registration: %s:%d\n", ip, registrationPort)
	fmt.Println()

	//logs all
	sendLog("Namenode set-up")
	sendLog(fmt.Sprintf("Main port: %d", namenodePort))
	sendLog(fmt.Sprintf("Heartbeat port: %d", heartbeatPort))
	sendLog(fmt.Sprintf("Registry port: %d", registrationPort))

	//loads metadata, the registry and the datanode counter
	loadMetadata()
	loadRegistry()
	loadDatanodeCounter()

	//logs
	sendLog("Waiting for the datanodes to register...")
	time.Sleep(2 * time.Second) //waits for the datanodes for a bit

	//launches the monitor datanodes and listen to heartbeats go routines in different threads to not block this process
	go monitorDatanodes()
	go listenHeartbeats()

	go func() { //creates another go routine
		regAddr := fmt.Sprintf(":%d", registrationPort) //sets the registration port
		regListener, err := net.Listen("tcp", regAddr)  //creates a listener in that port
		if err != nil {
			sendLog(fmt.Sprintf("Error in registry listener: %v", err))
			return
		}
		defer regListener.Close() //defers closing the listener

		sendLog(fmt.Sprintf("Listening to datanodes registrations in port: %d", registrationPort))

		for { //infinite loop
			conn, err := regListener.Accept() //accepts every connection
			if err != nil {
				continue
			}
			go handleDatanodeRegistration(conn) //fires another go routine to handle the registration through handleDatanodeRegistration
		}
	}()

	listener, err := net.Listen("tcp", fmt.Sprintf(":%d", namenodePort)) //creates a new listener for the client
	if err != nil {
		sendLog(fmt.Sprintf("Error listening: %v", err))
		os.Exit(1)
	}
	defer listener.Close() //defers closing the listener

	sendLog("Waiting for a client's connection...")

	for { //infinite loop
		conn, err := listener.Accept() //accepts any connection
		if err != nil {
			sendLog(fmt.Sprintf("Error accepting connection: %v", err))
			continue
		}
		go handleClient(conn) //fires a go routine to handle it
	}
}
