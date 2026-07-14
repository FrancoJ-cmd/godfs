package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"io"
	"math"
	"net"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"strings"
	"sync"
	"time"

	"DFS/utils"
)

// ==================== COLOR CONSTANTS ====================
const (
	ColorReset  = "\033[0m"
	ColorRed    = "\033[31m"
	ColorGreen  = "\033[32m"
	ColorYellow = "\033[33m"
	ColorBlue   = "\033[34m"
	ColorPurple = "\033[35m"
	ColorCyan   = "\033[36m"
	ColorWhite  = "\033[37m"
	ColorBold   = "\033[1m"
)

// ==================== CONFIGURATION ====================
var (
	blockSize = 1024 // 1KB blocks
)

// ==================== DATA STRUCTURES ====================

type NamenodeRequest struct { //struct of the requests we send the namenode
	Cmd        string `json:"cmd"`
	Filename   string `json:"filename,omitempty"`
	Blocks     int    `json:"blocks,omitempty"`
	Replicas   int    `json:"replicas,omitempty"`
	ClientHost string `json:"client_host,omitempty"`
	ClientPort int    `json:"client_port,omitempty"`
	Token      string `json:"token,omitempty"`
}

type NamenodeResponse struct { //struct of the answers we get from the namenode
	Status  string                 `json:"status"`
	Message string                 `json:"message"`
	Data    map[string]interface{} `json:"data,omitempty"`
}

type DatanodeRequest struct { //struct of the requests we send the datanodes
	Cmd      string `json:"cmd"`
	Filename string `json:"filename"`
	Block    string `json:"block"`
	Size     int    `json:"size,omitempty"`
	Token    string `json:"token,omitempty"`
}

type DatanodeResponse struct { //struct of the answers we get from the datanodes
	Status  string `json:"status"`
	Message string `json:"message"`
	Size    int    `json:"size,omitempty"`
}

// ==================== GLOBAL STATE ====================
var (
	clientPort   int        // the client's port
	namenodeAddr string     // the namenode's address (IP:port)
	logFile      *os.File   // the client's logfile
	consoleMutex sync.Mutex // the mutex used to write on the CLI
	promptActive = false    // boolean that indicates if the DFS> prompt is "active" to try and not break the interface
	logPort      int        // the lognode's port
	localIP      string     // the IP where the client is hosted (same as the lognode as we lunch it from the client)
)

// ==================== SAFE CONSOLE OUTPUT ====================

// clearLine clears the CLI's line to allow a cleaner look in the interface
func clearLine() {
	fmt.Print("\r\033[K")
}

// safePrint makes sure that if the DFS> prompt is active we clear the line before the system writes and then shows the DFS> prompt again
func safePrint(msg string) {
	consoleMutex.Lock()
	defer consoleMutex.Unlock()

	if promptActive {
		clearLine()
	}
	fmt.Print(msg)
	if promptActive {
		fmt.Print("DFS> ")
	}
}

// same as safePrint but a line instead (adds an end of line at the end)
func safePrintln(msg string) {
	safePrint(msg + "\n")
}

// ==================== LOGGING ====================

// sendLog "uploads"/sends a new log to the lognode for the global log file
func sendLog(msg string) {
	ts := time.Now().Format("2006-01-02 15:04:05")    //time format
	line := fmt.Sprintf("[%s] CLIENT: %s\n", ts, msg) //create the log line

	//creates a go-routine to deal with the logging so we don't block the process
	go func() {
		//write on local
		if logFile != nil {
			logFile.WriteString(line)
		}

		//send log to lognode
		if logPort != 0 {
			addr := net.JoinHostPort(localIP, fmt.Sprintf("%d", logPort))
			conn, err := net.DialTimeout("tcp", addr, 200*time.Millisecond)
			if err == nil {
				conn.Write([]byte(line)) //sends the line as an array of bytes
				conn.Close()
			}
		}
	}()
}

// ==================== COLOR HELPERS ====================

func green(s string) string  { return ColorGreen + s + ColorReset }
func red(s string) string    { return ColorRed + s + ColorReset }
func yellow(s string) string { return ColorYellow + s + ColorReset }
func blue(s string) string   { return ColorBlue + s + ColorReset }
func cyan(s string) string   { return ColorCyan + s + ColorReset }
func bold(s string) string   { return ColorBold + s + ColorReset }
func purple(s string) string { return ColorPurple + s + ColorReset }

// ==================== PROGRESS BAR ====================

// small function that draws a progress bar
func drawProgressBar(current, total int, width int) string {
	//if nothing was uploaded then fills the bar with "empty" rectangles
	if total == 0 {
		return "[" + strings.Repeat("░", width) + "] 0% (0/0)"
	}

	percent := float64(current) / float64(total)
	filled := int(percent * float64(width))

	//if soemthing was uploaded (total != 0), fills proportionally with "filled" rectangles
	bar := "["
	for i := 0; i < width; i++ {
		if i < filled {
			bar += "█"
		} else {
			bar += "░"
		}
	}
	bar += fmt.Sprintf("] %d%% (%d/%d)", int(percent*100), current, total)
	return bar
}

// small function that updates an already drawn bar according to the operation's progress
func updateProgress(current, total int) {
	consoleMutex.Lock()
	defer consoleMutex.Unlock()

	clearLine() //literally just clears the line and re-draws with the new values
	fmt.Print(blue(drawProgressBar(current, total, 20)))
}

// ==================== NAMENODE COMMUNICATION ====================

// sendToNamenode handles outgoing requests to the namenode
func sendToNamenode(req NamenodeRequest) (*NamenodeResponse, error) {
	conn, err := net.DialTimeout("tcp", namenodeAddr, 3*time.Second) //stablishes connection
	if err != nil {
		return nil, fmt.Errorf("failed to connect to namenode: %w", err)
	}
	defer conn.Close() //defers the closing of the connection

	conn.SetWriteDeadline(time.Now().Add(3 * time.Second)) //sets a time-limit of 3 seconds for sending the message
	enc := json.NewEncoder(conn)                           //creates the enconder for the outgoing messages
	if err := enc.Encode(&req); err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}

	conn.SetReadDeadline(time.Now().Add(5 * time.Second)) //sets a time-limit of 5 seconds but this time for reading an answer
	dec := json.NewDecoder(conn)                          //creates the decoder for the upcoming messages

	var resp NamenodeResponse //prepares the struct for the response
	if err := dec.Decode(&resp); err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}
	return &resp, nil
}

// ==================== FILE OPERATIONS ====================

// splitFileToBlocks reads a file and splits it into blocks of fixed size.
// it returns a slice of byte slices, each one containing up to blockSize bytes.
func splitFileToBlocks(path string, blockSize int) ([][]byte, error) {
	f, err := os.Open(path) //open's the target file in read-only mode
	if err != nil {
		return nil, err
	}
	defer f.Close() //defers closing the file

	var blocks [][]byte            //creates a slice of byte slices (what we will send through the connection)
	buf := make([]byte, blockSize) //block-sized buffer for the byte slices

	for {
		n, err := f.Read(buf) //reads up to blockSize bytes into the buffer
		if n > 0 {            //if there's content
			b := make([]byte, n)       //creates a byte slice that can exactly contain the bytes read
			copy(b, buf[:n])           //copies the valid portion of buff (since it's reused)
			blocks = append(blocks, b) //appends the contents into the blocks slice
		}
		if err != nil { //if there's an error
			if err == io.EOF { // if the error is EOF (end of file)
				break //then it's not an error, it's our queue to stop
			}
			return nil, err //if it's not EOF then we return the error (this time it IS an error)
		}
	}
	return blocks, nil
}

// formatBytes shows the ammount of bytes in "human readable" terms, instead of 2048B -> 2KB and such
func formatBytes(bytes int) string {
	const unit = 1024 // 1024B -> 1KB, 1024KB -> 1MB, ...

	if bytes < unit {
		return fmt.Sprintf("%d B", bytes) //if there's less than 1024 bytes then it's just bytes
	}

	div, exp := int64(unit), 0 //div -> unit in int64, exp -> how many times we can divide by 1024

	//determines how many times we can divide our byte ammount by 1024 to determine the unit (K,M,G,T,etc)
	for n := bytes / unit; n >= unit; n /= unit {
		div *= unit
		exp++
	}

	//format the result accordingly
	return fmt.Sprintf("%.2f %cB", float64(bytes)/float64(div), "KMGTPE"[exp])
}

// ==================== DATANODE COMMUNICATION ====================

// sendBlockToDatanode handles the uploading of blocks to datanodes
func sendBlockToDatanode(addr string, filename string, blockName string, data []byte) error {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second) //stablishes connection
	if err != nil {
		return fmt.Errorf("connection failed to %s: %w", addr, err)
	}
	defer conn.Close() //defers closing that connection

	req := DatanodeRequest{ //creates the request to the datanode
		Cmd:      "store",
		Filename: filename,
		Block:    blockName,
		Size:     len(data),
	}

	conn.SetWriteDeadline(time.Now().Add(3 * time.Second)) //sets a time-limit of 3 seconds for writing the message
	enc := json.NewEncoder(conn)                           //creates an encoder for the connection
	if err := enc.Encode(&req); err != nil {
		return fmt.Errorf("failed to send request: %w", err)
	}

	conn.SetReadDeadline(time.Now().Add(3 * time.Second)) //sets a time-limit of 3 seconds but this time for reading the answer
	dec := json.NewDecoder(conn)                          //creates a decoder for the connection
	var resp DatanodeResponse                             //prepares a struct for the response
	if err := dec.Decode(&resp); err != nil {
		return fmt.Errorf("failed to receive ACK: %w", err)
	}

	if resp.Status != "ok" { //if status of the response is not "ok" then there was a problem
		return fmt.Errorf("datanode rejected: %s", resp.Message)
	}

	conn.SetWriteDeadline(time.Now().Add(5 * time.Second)) //new time-limit for writing but the block's data this time (5 seconds)
	if _, err := conn.Write(data); err != nil {
		return fmt.Errorf("failed to send data: %w", err)
	}

	return nil
}

// getBlockFromDatanode handles the download of blocks from datanodes
func getBlockFromDatanode(addr string, filename string, blockName string) ([]byte, error) {
	conn, err := net.DialTimeout("tcp", addr, 3*time.Second) //stablishes connection
	if err != nil {
		return nil, fmt.Errorf("connection failed: %w", err)
	}
	defer conn.Close() //defers closing the connection

	req := DatanodeRequest{ //creates the request
		Cmd:      "read",
		Filename: filename,
		Block:    blockName,
	}

	conn.SetWriteDeadline(time.Now().Add(3 * time.Second)) //sets a 3 seconds time-limit for writing the request
	enc := json.NewEncoder(conn)                           //creates the ecoder for the connection
	if err := enc.Encode(&req); err != nil {
		return nil, fmt.Errorf("failed to send request: %w", err)
	}

	conn.SetReadDeadline(time.Now().Add(5 * time.Second)) //sets the 5 seconds time-limit for reading the response
	reader := bufio.NewReader(conn)                       //creates a reader/buffer for the response
	jsonLine, err := reader.ReadBytes('\n')               // reads until the end of line (that first part is the DatanodeResponse, the rest is the actual block)
	if err != nil {
		return nil, fmt.Errorf("failed to read response: %w", err)
	}

	var resp DatanodeResponse                               //creates the struct for the response
	if err := json.Unmarshal(jsonLine, &resp); err != nil { //"decodes" the DatanodeResponse
		return nil, fmt.Errorf("failed to parse JSON: %w", err)
	}

	if resp.Status != "ok" { //checks if the status is "ok"
		return nil, fmt.Errorf("datanode error: %s", resp.Message)
	}

	data := make([]byte, resp.Size)                      //if everything is "ok" then creates the block as a slice of bytes with the size the datanode gave us
	if _, err := io.ReadFull(reader, data); err != nil { //reads the rest of the response dumping it into the data block
		return nil, fmt.Errorf("failed to read data: %w", err)
	}

	return data, nil
}

// ==================== DYNAMIC REPLICATION FORMULA ====================

// calculateReplicas literally just calculates the "level of redundancy" we want based on the number of datanodes available
func calculateReplicas(numNodes float64) int {
	return int(math.Ceil(numNodes / 2)) //we want about half of the nodes in redundancy
}

// ==================== COMMANDS ====================

// cmdPut handles the command "put"
func cmdPut(parts []string) {
	if len(parts) < 2 { //the command should have 2 parts: put + filename
		safePrintln(red("❌") + " Usage: put <file>")
		return
	}

	filename := parts[1]                                    //takes the filename
	path := filepath.Join("client_data", "files", filename) //creates the relative path to the file

	if _, err := os.Stat(path); os.IsNotExist(err) { //checks if the file exists
		safePrintln(red("❌") + fmt.Sprintf(" File %s not found in client_data/files/", filename))
		return
	}

	//gets file info
	fileInfo, _ := os.Stat(path)
	fileSize := fileInfo.Size()

	blocks, err := splitFileToBlocks(path, blockSize) //splits the file into blocks
	if err != nil {
		safePrintln(red("❌") + " Error reading file: " + err.Error())
		return
	}

	numBlocks := len(blocks) //calculates the number of blocks

	req := NamenodeRequest{Cmd: "status"} //generates the request for the namenode
	resp, err := sendToNamenode(req)      //sends the request to namenode
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}

	if resp.Status != "ok" { //checks that the status of the response is "ok"
		safePrintln(red("❌") + " " + resp.Message)
		return
	}

	replicas := calculateReplicas(resp.Data["onlineDatanodes"].(float64)) // Calculates replicas / redundancy

	//prints the information through the CLI
	safePrintln("\n" + blue("📤 Uploading") + " " + bold(filename) + "...")
	safePrintln("   ├─ Size: " + cyan(formatBytes(int(fileSize))))
	safePrintln("   ├─ Blocks: " + cyan(fmt.Sprintf("%d", numBlocks)) + " (" + cyan(formatBytes(blockSize)) + " each)")
	safePrintln("   └─ Replicas: " + cyan(fmt.Sprintf("%d", replicas)))

	//logs the info
	sendLog(fmt.Sprintf("PUT: %s (%d blocks, %d replicas)", filename, numBlocks, replicas))

	//checks if the file exists - auto overwrite
	checkReq := NamenodeRequest{Cmd: "info", Filename: filename} //asks for info on the file
	checkResp, _ := sendToNamenode(checkReq)
	if checkResp != nil && checkResp.Status == "ok" { //if there's information on the file already that means it already exists in the DFS
		safePrintln(yellow("\n⚠️  File exists - removing old version..."))
		rmReq := NamenodeRequest{Cmd: "rm", Filename: filename} //if it exists it first removes it (rm) from the DFS to ensure it doesn't leave behind any outdated / useless data
		if rmResp, err := sendToNamenode(rmReq); err != nil || rmResp.Status != "ok" {
			safePrintln(red("❌") + " Failed to remove old version")
			return
		}
		safePrintln(green("✓") + " Old version removed")
	}

	req = NamenodeRequest{ //generates the put request
		Cmd:        "put",
		Filename:   filename,
		Blocks:     numBlocks,
		Replicas:   replicas,
		ClientHost: localIP,
		ClientPort: clientPort,
	}

	resp, err = sendToNamenode(req) //sends the request
	if err != nil {
		safePrintln(red("❌") + " Error contacting namenode: " + err.Error())
		return
	}
	if resp.Status != "ok" { //checks the response status is "ok"
		safePrintln(red("❌") + " Namenode: " + resp.Message)
		return
	}

	blocksData, ok := resp.Data["blocks"].(map[string]interface{}) //takes the list of datanodes it has to send each block to
	if !ok {
		safePrintln(red("❌") + " Invalid namenode response")
		return
	}

	//sends blocks with progress-bar
	safePrint("\nSending blocks: ")
	successCount := 0                //tracks how many operations succeded
	errorCount := 0                  //tracks how many operations failed
	totalOps := numBlocks * replicas //total ammount of operations there'll be

	currentOp := 0 //current operation

	//goes through each block and looks for the datanodes it will have to send it to
	for i, blockData := range blocks {
		blockName := fmt.Sprintf("block_%03d", i)              //generates the name of the block to send (the blocks are named block_001, block_002, etc.)
		datanodes, ok := blocksData[blockName].([]interface{}) //looks for that block in the structure received from namenode
		if !ok {                                               //if it can't obtain the datanode list it assumes all the uploads fail and updates the errorCount and currentOp accordingly
			errorCount += replicas
			currentOp += replicas
			continue
		}

		for _, dn := range datanodes { //otherwise it means it got the datanodes so it goes thorugh each one turns them into string (datanode = datanode's address)
			addr, ok := dn.(string)
			if !ok { //if it wasn't able to turn it into a string it fails
				errorCount++
				currentOp++
				continue
			}

			if err := sendBlockToDatanode(addr, filename, blockName, blockData); err != nil { //sends the block to the datanode
				sendLog(fmt.Sprintf("Error sending %s to %s: %v", blockName, addr, err))
				errorCount++
			} else {
				successCount++
			}
			currentOp++
			updateProgress(currentOp, totalOps) //updates the progress bar
		}
	}

	clearLine() //clears the line when it finishes

	//transaction confirmation
	safePrint("Confirming transaction... ")
	confirmReq := NamenodeRequest{Cmd: "confirm_put", Filename: filename}
	if confirmResp, err := sendToNamenode(confirmReq); err == nil && confirmResp.Status == "ok" { //sends a confirmation to the namenode
		safePrintln(green("✓"))
	} else {
		safePrintln(yellow("⚠"))
	}

	//informs the user of any errors through the CLI
	if errorCount > 0 {
		safePrintln(yellow("\n⚠️  File uploaded with errors"))
		safePrintln("   • " + green(fmt.Sprintf("%d", successCount)) + " blocks OK")
		safePrintln("   • " + red(fmt.Sprintf("%d", errorCount)) + " failures")
	} else {
		safePrintln(green("\n✅ File uploaded successfully"))
		safePrintln("   • " + cyan(fmt.Sprintf("%d", numBlocks)) + " blocks distributed")
		safePrintln("   • " + cyan(fmt.Sprintf("%d", replicas)) + " replicas per block")

		//removes the original file
		if err := os.Remove(path); err != nil {
			safePrintln(yellow("   ⚠️  Could not remove original file"))
		} else {
			safePrintln("   • Original removed from local storage")
		}

		safePrintln("\n" + blue("💡") + " Use " + bold("'get "+filename+"'") + " to retrieve it")
	}
}

// cmdGet handles the command "get"
func cmdGet(parts []string) {
	if len(parts) < 2 { //it should have 2 parts: get + "filename"
		safePrintln(red("❌") + " Usage: get <file>")
		return
	}
	filename := parts[1] //gets the filename

	req := NamenodeRequest{Cmd: "get", Filename: filename} //generates a request for the namenode
	resp, err := sendToNamenode(req)                       //sends the request to the namenode
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}
	if resp.Status != "ok" { //checks that the response status is "ok"
		safePrintln(red("❌") + " Namenode: " + resp.Message)
		return
	}

	numBlocksFloat, _ := resp.Data["numBlocks"].(float64)          //gets the number of blocks of the file in a float format
	numBlocks := int(numBlocksFloat)                               //turns the number of blocks to an integer
	blocksData, ok := resp.Data["blocks"].(map[string]interface{}) //retrieves the data of each block (what datanode they are located in)
	if !ok {                                                       //checks that it was in fact able to retrieve said data
		safePrintln(red("❌") + " Invalid namenode response")
		return
	}

	safePrintln("\n" + blue("📥 Downloading") + " " + bold(filename) + fmt.Sprintf(" (%d blocks)...", numBlocks))
	sendLog(fmt.Sprintf("GET: downloading %s (%d blocks)", filename, numBlocks))

	//access the local files folder and prepares the target file
	os.MkdirAll("client_data/files", 0755)
	outPath := filepath.Join("client_data", "files", filename)
	outFile, err := os.Create(outPath)
	if err != nil {
		safePrintln(red("❌") + " Error creating file: " + err.Error())
		return
	}

	successCount := 0 //keeps track of the successful operations
	retryCount := 0   //keeps track of the failed operations

	for i := 0; i < numBlocks; i++ {
		blockName := fmt.Sprintf("block_%03d", i)              //generates the block's name (all the blocks have names with the format block_001, block_002, etc.)
		datanodes, ok := blocksData[blockName].([]interface{}) //access that block's data (datanodes it's stored in)
		if !ok || len(datanodes) == 0 {                        //if it can't access the information or the datanodes are 0 then it fails
			safePrintln(red(fmt.Sprintf("\n❌ No datanodes for %s", blockName)))
			outFile.Close()
			os.Remove(outPath)
			return
		}

		//tries all replicas in order (replica fallback)
		var data []byte     //the block's data
		var lastErr error   //the error of the last tried datanode
		downloaded := false //boolean that indicates if the block was in fact downloaded

		for j, dn := range datanodes { //goes through every datanode
			addr, _ := dn.(string)                                          //convers to string (datanode = datanode's address)
			data, lastErr = getBlockFromDatanode(addr, filename, blockName) //tries to get the block from the datanode
			if lastErr == nil {                                             //if there is no error
				downloaded = true //it WAS downloaded
				if j > 0 {        //if it's not the first cicle then there were retries
					retryCount++
				}
				break //we exit, there's no need to look for the block in the other datanodes
			} //otherwise we keep trying
		}

		if !downloaded { //if we got out of the cicle and downloaded is not true then we didn't get the block
			safePrintln(red(fmt.Sprintf("\n❌ Failed to download %s: %v", blockName, lastErr)))
			outFile.Close()
			os.Remove(outPath)
			return
		}

		outFile.Write(data)                     //we write our data in the file we are "building"
		successCount++                          //update our success count
		updateProgress(successCount, numBlocks) //update the progress-bar
	}

	outFile.Close() //closes the target file
	clearLine()     //clears the line

	if successCount == numBlocks { //if we got every block we inform the user and log it
		sendLog(fmt.Sprintf("GET completed: %s downloaded successfully", filename))
		safePrintln(green("\n✅ File downloaded successfully"))
		safePrintln("   • Location: " + cyan(outPath))
		safePrintln("   • Blocks: " + cyan(fmt.Sprintf("%d/%d", successCount, numBlocks)))
		if retryCount > 0 { // if there was retries we tell the user
			safePrintln("   • Retries: " + yellow(fmt.Sprintf("%d", retryCount)))
		}
	} else { //if we didn't get every block we inform the user
		safePrintln(red("\n❌ Download incomplete"))
	}
}

// cmdStatus handles the "status" command
func cmdStatus() {
	req := NamenodeRequest{Cmd: "status"} //generates the request for the namenode
	resp, err := sendToNamenode(req)      //sends the request to the namenode
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}

	if resp.Status != "ok" { //checks that the response status is "ok"
		safePrintln(red("❌") + " " + resp.Message)
		return
	}

	//retrieves all the data from the response
	totalDN := int(resp.Data["totalDatanodes"].(float64))
	onlineDN := int(resp.Data["onlineDatanodes"].(float64))
	totalFiles := int(resp.Data["totalFiles"].(float64))
	totalBlocks := int(resp.Data["totalBlocks"].(float64))

	//shows the data through the CLI
	safePrintln("\n╔═══════════════════════════════════════════════╗")
	safePrintln("║" + bold("           CLUSTER STATUS") + "                  ║")
	safePrintln("╠═══════════════════════════════════════════════╣")
	safePrintln(fmt.Sprintf("║ Datanodes:  %s total (%s online, %s offline) ║",
		cyan(fmt.Sprintf("%d", totalDN)),
		green(fmt.Sprintf("%d", onlineDN)),
		red(fmt.Sprintf("%d", totalDN-onlineDN))))
	safePrintln(fmt.Sprintf("║ Files:      %-33s ║", cyan(fmt.Sprintf("%d", totalFiles))))
	safePrintln(fmt.Sprintf("║ Blocks:     %-33s ║", cyan(fmt.Sprintf("%d", totalBlocks))))
	safePrintln("╚═══════════════════════════════════════════════╝")

	safePrintln("\n" + bold("DATANODES:"))

	datanodes := resp.Data["datanodes"].([]interface{}) //retrieves the data for each datanode
	for _, dn := range datanodes {
		dnMap := dn.(map[string]interface{})
		name := dnMap["name"].(string)
		status := dnMap["status"].(string)
		addr := dnMap["address"].(string)
		blocks := int(dnMap["blockCount"].(float64))
		lastSeen := dnMap["lastSeen"].(string)

		icon := green("✓")
		statusColor := green
		if status == "offline" {
			icon = red("✗")
			statusColor = red
		}

		safePrintln(fmt.Sprintf("  %s %-12s %-20s [%s blocks]  Last: %s",
			icon, statusColor(name), cyan(addr), cyan(fmt.Sprintf("%d", blocks)), lastSeen))
	}
	safePrintln("")
}

//FOR THE REST OF THE STATUS-STYLE COMMANDS PLEASE REFER TO THE PREVIOUS CMD FUNCTIONS TO UNDERSTAND THE PROCESS

// cmdHealth handles the "health" command
func cmdHealth() {
	req := NamenodeRequest{Cmd: "health"}
	resp, err := sendToNamenode(req)
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}

	if resp.Status != "ok" {
		safePrintln(red("❌") + " " + resp.Message)
		return
	}

	safePrintln("\n" + bold("🏥 CLUSTER HEALTH CHECK"))

	// Datanodes health
	safePrintln(bold("\nDatanodes:"))
	datanodes := resp.Data["datanodes"].([]interface{})
	for _, dn := range datanodes {
		dnMap := dn.(map[string]interface{})
		name := dnMap["name"].(string)
		status := dnMap["status"].(string)
		addr := dnMap["address"].(string)
		blocks := int(dnMap["blockCount"].(float64))

		icon := green("✓")
		healthMsg := green("Healthy")
		if status == "offline" {
			icon = red("✗")
			healthMsg = red("Offline")
		}

		safePrintln(fmt.Sprintf("  %s %-12s %-20s [%d blocks]  %s",
			icon, name, addr, blocks, healthMsg))
	}

	//files health
	safePrintln(bold("\nFiles:"))
	files := resp.Data["files"].(map[string]interface{})
	if len(files) == 0 {
		safePrintln("  " + yellow("No files in system"))
	} else {
		for filename, fileData := range files {
			fileMap := fileData.(map[string]interface{})
			available := int(fileMap["available"].(float64))
			expected := int(fileMap["expected"].(float64))

			icon := green("✓")
			msg := green(fmt.Sprintf("All replicas available (%d/%d)", available, expected))
			if available < expected {
				icon = yellow("⚠")
				msg = yellow(fmt.Sprintf("Missing %d replica(s) (%d/%d)", expected-available, available, expected))
			}

			safePrintln(fmt.Sprintf("  %s %-20s %s", icon, filename, msg))
		}
	}

	//overall status
	overallStatus := resp.Data["overall"].(string)
	statusIcon := green("🟢")
	statusMsg := green("HEALTHY")
	if overallStatus == "degraded" {
		statusIcon = yellow("🟡")
		statusMsg = yellow("DEGRADED")
	} else if overallStatus == "critical" {
		statusIcon = red("🔴")
		statusMsg = red("CRITICAL")
	}

	safePrintln(bold("\nOverall Status: ") + statusIcon + " " + statusMsg)
	safePrintln("")
}

// cmdLs handles the "ls" command
func cmdLs() {
	req := NamenodeRequest{Cmd: "ls"}
	resp, err := sendToNamenode(req)
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}

	if resp.Status != "ok" {
		safePrintln(red("❌") + " " + resp.Message)
		return
	}

	files, ok := resp.Data["files"].([]interface{})
	if !ok || len(files) == 0 {
		safePrintln(yellow("\n📂 No files in DFS"))
		return
	}

	safePrintln(fmt.Sprintf("\n%s %s (%d files):", blue("📂"), bold("Files in DFS"), len(files)))
	for _, f := range files {
		safePrintln("  • " + cyan(f.(string)))
	}
	safePrintln("")
}

// cmdInfo handles the "info" command
func cmdInfo(parts []string) {
	if len(parts) < 2 {
		safePrintln(red("❌") + " Usage: info <file>")
		return
	}

	req := NamenodeRequest{Cmd: "info", Filename: parts[1]}
	resp, err := sendToNamenode(req)
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}

	if resp.Status != "ok" {
		safePrintln(red("❌") + " " + resp.Message)
		return
	}

	out, _ := json.MarshalIndent(resp.Data, "", "  ")
	safePrintln("\n" + blue("ℹ️  File Information:"))
	safePrintln(string(out))
	safePrintln("")
}

// cmdRm handles the "rm" (remove) command
func cmdRm(parts []string) {
	if len(parts) < 2 {
		safePrintln(red("❌") + " Usage: rm <file>")
		return
	}

	filename := parts[1]
	safePrint(fmt.Sprintf("\n%s Removing %s... ", yellow("🗑️"), bold(filename)))

	req := NamenodeRequest{Cmd: "rm", Filename: filename}
	resp, err := sendToNamenode(req)
	if err != nil {
		safePrintln(red("❌") + " Error: " + err.Error())
		return
	}

	if resp.Status != "ok" {
		safePrintln(red("❌") + " " + resp.Message)
		return
	}

	safePrintln(green("✓"))
	safePrintln(green("✅ File removed from DFS"))
	safePrintln("")
}

// cmdHelp shows the user a list of available commands in the DFS interface
func cmdHelp() {
	safePrintln("\n" + bold("📚 AVAILABLE COMMANDS:"))
	safePrintln("  " + cyan("put <file>") + "  - Upload file to DFS")
	safePrintln("  " + cyan("get <file>") + "             - Download file from DFS")
	safePrintln("  " + cyan("rm <file>") + "              - Remove file from DFS")
	safePrintln("  " + cyan("ls") + "                     - List files")
	safePrintln("  " + cyan("info <file>") + "            - Show file information")
	safePrintln("  " + cyan("status") + "                 - Show cluster status")
	safePrintln("  " + cyan("health") + "                 - Check cluster health")
	safePrintln("  " + cyan("help") + "                   - Show this help")
	safePrintln("  " + cyan("exit") + "                   - Exit the system")
	safePrintln("")
}

// ==================== REPL ====================

// repl is in charge of handling the user's input
func repl() {
	reader := bufio.NewReader(os.Stdin) //creates a new reader (reads the user's input in the CLI)
	for {                               //starts it's service cicle

		//activates the DFS> prompt (handling the mutex)
		consoleMutex.Lock()
		promptActive = true
		fmt.Print("DFS> ")
		consoleMutex.Unlock()

		line, _ := reader.ReadString('\n') //reads the user's input

		//marks the prompt as false
		consoleMutex.Lock()
		promptActive = false
		consoleMutex.Unlock()

		line = strings.TrimSpace(line) //trims the spaces in the command
		if line == "" {                //if the command is empty it continues
			continue
		}

		parts := strings.Fields(line) //separates the command in parts
		cmd := parts[0]               //the part 0 is the command per se (put, get, ls, etc.)

		switch cmd { //fires the appropiate function depending on the cmd
		case "put":
			cmdPut(parts)
		case "get":
			cmdGet(parts)
		case "rm":
			cmdRm(parts)
		case "ls":
			cmdLs()
		case "info":
			cmdInfo(parts)
		case "status":
			cmdStatus()
		case "health":
			cmdHealth()
		case "help":
			cmdHelp()
		case "exit", "quit": //if the user sent "exit" or "quit"
			//logs the shutdown and says bye
			sendLog("Shutting down client")
			safePrintln(green("\n👋 Goodbye!"))
			if logFile != nil {
				logFile.Close() //closes the local logfile
			}
			exec.Command("pkill", "-f", "lognode").Run() //stops the lognode
			os.Exit(0)                                   //closes
		default: //if the command isn't valid then we inform the user
			safePrintln(red("❌") + fmt.Sprintf(" Unknown command: %s", cmd))
			safePrintln(blue("💡") + " Type " + bold("'help'") + " to see available commands")
		}
	}
}

// ==================== STARTUP ====================

// printBanner just shows a banner of the DFS
func printBanner() {
	safePrintln("\n╔═══════════════════════════════════════════╗")
	safePrintln("║" + bold("    DISTRIBUTED FILE SYSTEM - DFS") + "      ║")
	safePrintln("║" + bold("            Lab 4 - 2025") + "              ║")
	safePrintln("╚═══════════════════════════════════════════╝\n")
}

// setupClient handles the set up
func setupClient() error {
	//create local directories if they don't exist
	os.MkdirAll("client_data", 0755)
	os.MkdirAll("client_data/files", 0755)

	//open log file
	f, err := os.OpenFile("client_data/client.log", os.O_APPEND|os.O_CREATE|os.O_WRONLY, 0644)
	if err != nil {
		return fmt.Errorf("failed to open log file: %w", err)
	}
	logFile = f

	//find a free port for the client
	port, err := utils.FindFreePort(5000, 5999)
	if err != nil {
		return fmt.Errorf("no free port available: %w", err)
	}
	clientPort = port

	return nil
}

// launchLognode launches the lognode's process
func launchLognode(startPort int) (int, error) {
	lognodePort, err := utils.FindFreePort(startPort, 5999) //finds a free port for the lognode
	if err != nil {
		return 0, fmt.Errorf("could not find a free port for the lognode: %v", err)
	}

	cmd := exec.Command("go", "run", "lognode.go", "--port", strconv.Itoa(lognodePort)) //launches it on that free port
	logPort = lognodePort                                                               //set's up the variable for the lognode's port
	//set's the lognode's out device to the same from the client's
	cmd.Stdout = os.Stdout
	cmd.Stderr = os.Stderr

	if err := cmd.Start(); err != nil {
		return 0, fmt.Errorf("error starting lognode: %v", err)
	}

	time.Sleep(300 * time.Millisecond) //wait for it to set up properly
	return logPort, nil
}

// ==================== MAIN ====================

func main() {
	printBanner() //prints DFS' banner

	//sets-up client
	if err := setupClient(); err != nil {
		fmt.Fprintf(os.Stderr, red("❌")+" Setup failed: %v\n", err)
		os.Exit(1)
	}

	//launches lognode
	_, err := launchLognode(clientPort + 1)
	if err != nil {
		fmt.Fprintf(os.Stderr, red("❌")+" Setup failed: %v\n", err)
		os.Exit(1)
	}

	//detects the local IP
	getlocalIP, err := utils.GetLocalIP()
	if err != nil {
		fmt.Fprintf(os.Stderr, red("❌")+" Setup failed: %v\n", err)
		os.Exit(1)
	}
	localIP = getlocalIP

	//informs the user through the CLI
	safePrintln(blue("🌐 Network Configuration:"))
	safePrintln("   • Local IP: " + cyan(localIP))
	safePrintln("   • Client Port: " + cyan(fmt.Sprintf("%d", clientPort)))
	safePrintln("   • Lognode Port: " + cyan(fmt.Sprintf("%d", logPort)))
	safePrintln("")

	//get namenode's address
	reader := bufio.NewReader(os.Stdin)

	for {
		safePrint(blue("⚙️  Enter Namenode address (IP:port): "))
		input, _ := reader.ReadString('\n')
		input = strings.TrimSpace(input)

		//validate format
		host, port, err := utils.ParseAddress(input)
		if err != nil {
			safePrintln(red("❌") + " Invalid format. Use IP:port (e.g., 192.168.1.100:5000)")
			continue
		}

		namenodeAddr = fmt.Sprintf("%s:%d", host, port)

		//test connection
		safePrint(blue("🔗 Testing connection to namenode... "))
		testReq := NamenodeRequest{Cmd: "ping"}
		if resp, err := sendToNamenode(testReq); err == nil && resp.Status == "ok" {
			safePrintln(green("✓"))
			break
		} else {
			safePrintln(red("✗"))
			safePrintln(yellow("⚠️  Cannot connect to namenode. Please check:"))
			safePrintln("   • Namenode is running")
			safePrintln("   • IP address is correct")
			safePrintln("   • Port is correct")
			safePrintln("   • Network connectivity")
			safePrintln("")
			safePrint(blue("🔄 Try again? (y/n): "))
			retry, _ := reader.ReadString('\n')
			if strings.ToLower(strings.TrimSpace(retry)) != "y" {
				safePrintln(red("\n❌ Setup aborted"))
				os.Exit(1)
			}
			safePrintln("")
		}
	}

	//log the connections
	sendLog(fmt.Sprintf("Client initialized at %s:%d", localIP, clientPort))
	sendLog(fmt.Sprintf("Client launched Lognode at: %s:%d", localIP, logPort))
	sendLog(fmt.Sprintf("Client connected to namenode at %s", namenodeAddr))

	safePrintln("\n╔═══════════════════════════════════════════╗")
	safePrintln("║" + green("        ✅ DFS CLIENT READY") + "            ║")
	safePrintln("╚═══════════════════════════════════════════╝\n")
	safePrintln(blue("📖") + " Type " + bold("'help'") + " to see available commands\n")

	//start REPL
	repl()
}
