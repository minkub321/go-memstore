package main

import (
	"bufio"
	"encoding/json"
	"fmt"
	"log"
	"net/http" 
	"os"
	"strings"
	"sync"
)
const (
	AOF_FILE = "store.aof"
	PORT     = ":8080" 
)


type SafeStore struct {
	mu      sync.RWMutex
	data    map[string]string
	aofChan chan string
	aofFile *os.File
}

func NewSafeStore() *SafeStore {
	store := &SafeStore{
		data:    make(map[string]string),
		aofChan: make(chan string, 100),
	}
	file, err := os.OpenFile(AOF_FILE, os.O_APPEND|os.O_CREATE|os.O_RDWR, 0644)
	if err != nil {
		log.Fatalf("Fatal: Cannot open AOF file: %v", err)
	}
	store.aofFile = file
	store.loadAOF()
	go store.aofWriter()
	return store
}

func (s *SafeStore) loadAOF() {
	log.Println("Loading data from AOF...")

	fileScanner := bufio.NewScanner(s.aofFile)
	for fileScanner.Scan() {
		line := fileScanner.Text()
		parts := strings.Fields(line)
		if len(parts) == 3 && strings.ToUpper(parts[0]) == "SET" {
			s.data[parts[1]] = parts[2]
		}
	}
	log.Println("AOF loading complete.")
}

func (s *SafeStore) aofWriter() {
	for cmd := range s.aofChan {
		if _, err := s.aofFile.WriteString(cmd + "\n"); err != nil {
			log.Printf("AOF Write Error: %v", err)
		}
	}
}

func (s *SafeStore) Set(key, value string) {
	s.mu.Lock()
	defer s.mu.Unlock()
	s.data[key] = value
	cmd := fmt.Sprintf("SET %s %s", key, value)
	select {
	case s.aofChan <- cmd:
	default:
		log.Println("Warning: AOF Channel is full. Dropping log.")
	}
}

func (s *SafeStore) Get(key string) (string, bool) {
	s.mu.RLock()
	defer s.mu.RUnlock()
	val, ok := s.data[key]
	return val, ok
}

func (s *SafeStore) Close() {
	close(s.aofChan)
	s.aofFile.Close()
}


func serveHome(w http.ResponseWriter, r *http.Request) {
	w.Header().Set("Content-Type", "text/html")
	w.Write([]byte(`
	<html>
		<head><title>Go-MemStore Web UI</title></head>
		<body style="font-family: sans-serif; max-width: 600px; margin: auto; padding: 20px;">
			<h2>Go-MemStore (Web Interface)</h2>
			
			<form id="commandForm" style="display: flex; gap: 10px; margin-bottom: 20px;">
				<select id="cmd" style="padding: 5px;">
					<option value="GET">GET</option>
					<option value="SET">SET</option>
				</select>
				<input type="text" id="key" placeholder="Key" required style="padding: 5px; flex-grow: 1;">
				<input type="text" id="value" placeholder="Value (for SET)" style="padding: 5px; flex-grow: 1;">
				<input type="submit" value="Run" style="padding: 5px 10px;">
			</form>
			
			<h3>Result:</h3>
			<pre id="result" style="background: #f4f4f4; padding: 15px; border-radius: 5px; min-height: 50px;"></pre>

			<script>
				const form = document.getElementById('commandForm');
				const cmdEl = document.getElementById('cmd');
				const keyEl = document.getElementById('key');
				const valEl = document.getElementById('value');
				const resEl = document.getElementById('result');

			
				cmdEl.onchange = () => {
					valEl.style.display = (cmdEl.value === 'SET') ? 'block' : 'none';
				};
				cmdEl.onchange(); 

				
				form.onsubmit = async (e) => {
					e.preventDefault();
					resEl.textContent = 'Loading...';

					const payload = {
						cmd: cmdEl.value,
						key: keyEl.value,
						value: (cmdEl.value === 'SET') ? valEl.value : ''
					};

					try {
						const response = await fetch('/api/command', {
							method: 'POST',
							headers: { 'Content-Type': 'application/json' },
							body: JSON.stringify(payload)
						});
						
						if (!response.ok) throw new Error('Network response was not ok');
						
						const textResult = await response.text();
						resEl.textContent = textResult;

					} catch (err) {
						resEl.textContent = 'Error: ' + err.message;
					}
					
					
					if (cmdEl.value === 'SET') {
						valEl.value = '';
					}
				};
			</script>
		</body>
	</html>
	`))
}


func handleCommand(store *SafeStore) http.HandlerFunc {
	

	type CommandRequest struct {
		Cmd   string `json:"cmd"`
		Key   string `json:"key"`
		Value string `json:"value"`
	}

	return func(w http.ResponseWriter, r *http.Request) {
		if r.Method != "POST" {
			http.Error(w, "Only POST method is allowed", http.StatusMethodNotAllowed)
			return
		}

		
		var req CommandRequest
		if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
			http.Error(w, "Invalid JSON request", http.StatusBadRequest)
			return
		}

		cmd := strings.ToUpper(req.Cmd)

		
		switch cmd {
		case "SET":
			if req.Key == "" {
				http.Error(w, "ERROR: Key is required for 'SET'", http.StatusBadRequest)
				return
			}
			store.Set(req.Key, req.Value)
			w.Write([]byte("OK")) 

		case "GET":
			if req.Key == "" {
				http.Error(w, "ERROR: Key is required for 'GET'", http.StatusBadRequest)
				return
			}
			val, ok := store.Get(req.Key)
			if !ok {
				w.Write([]byte("(nil)"))
			} else {
				w.Write([]byte(val))
			}

		default:
			http.Error(w, fmt.Sprintf("ERROR: Unknown command '%s'", cmd), http.StatusBadRequest)
		}
	}
}

func main() {
	log.Printf("Starting Go-MemStore on HTTP port %s", PORT)
	store := NewSafeStore()
	defer store.Close() 
	http.HandleFunc("/", serveHome)                
	http.HandleFunc("/api/command", handleCommand(store)) 
	log.Fatal(http.ListenAndServe(PORT, nil))
}