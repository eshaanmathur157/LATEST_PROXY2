import requests
import time
import sys
from multiprocessing import shared_memory

# --- Configuration ---
RPC_URL = "https://mainnet.helius-rpc.com/?api-key=2715cbc5-1a98-4a3f-b414-939525576f1c"
headers = {"Content-Type": "application/json"}

# --- Shared Memory Config (Must match C++ exactly) ---
SHM_NAME = "solana_json_shm"
SHM_SIZE = 15 * 1024 * 1024  # 15MB
FLAG_OFFSET = 0
SIZE_OFFSET = 1
DATA_OFFSET = 9

def main():
    # --- 1. Initialize Shared Memory ---
    try:
        shm = shared_memory.SharedMemory(name=SHM_NAME, create=True, size=SHM_SIZE)
        shm.buf[FLAG_OFFSET] = 0  # Initialize flag to 0 (meaning "waiting for Python to write")
        print(f"✅ Created shared memory block: {SHM_NAME} ({SHM_SIZE // (1024*1024)} MB)")
    except FileExistsError:
        shm = shared_memory.SharedMemory(name=SHM_NAME, create=False)
        shm.buf[FLAG_OFFSET] = 0
        print(f"✅ Attached to existing shared memory block: {SHM_NAME}")

    try:
        # --- 2. Get the latest starting slot ---
        print("🚀 Fetching the latest slot number from Helius...")
        get_slot_payload = {"jsonrpc": "2.0", "id": 1, "method": "getSlot"}
        
        response = requests.post(RPC_URL, json=get_slot_payload, headers=headers)
        response.raise_for_status()
        
        latest_slot = response.json().get("result")
        if not latest_slot:
            print("❌ Could not retrieve the latest slot. Exiting.")
            sys.exit(1)
            
        print(f"🎯 Starting block sequence from slot: {latest_slot}\n")

        # --- 3. The 30-Block Loop ---
        for i in range(30):
            current_slot = latest_slot + i
            print(f"[{i+1}/30] 🚀 Fetching block data for slot: {current_slot}...")
            
            get_block_payload = {
                "jsonrpc": "2.0",
                "id": 1,
                "method": "getBlock",
                "params": [
                    current_slot,
                    {
                        "encoding": "json",
                        "maxSupportedTransactionVersion": 0,
                        "transactionDetails": "full",
                        "rewards": False
                    }
                ]
            }
            
            # Make the request
            start_time = time.time()
            response = requests.post(RPC_URL, json=get_block_payload, headers=headers)
            fetch_duration = time.time() - start_time
            
            # Check for HTTP errors
            if response.status_code != 200:
                print(f"   ⚠️ HTTP {response.status_code} Error. Skipping...")
                time.sleep(7)
                continue

            # Check if Solana actually produced a block here (skipped slot check)
            block_data = response.json()
            if block_data.get("result") is None:
                print(f"   ℹ️ Slot {current_slot} was skipped by the network. Moving to next...")
                time.sleep(7)
                continue

            # We use response.content to get the raw bytes directly (faster than encoding the JSON again)
            raw_json_bytes = response.content
            data_size_bytes = len(raw_json_bytes)
            
            print(f"   ✅ Success! Size: {data_size_bytes / (1024*1024):.2f} MB | Fetch time: {fetch_duration:.2f}s")

            # --- 4. Write to Shared Memory ---
            # Wait for C++ to finish reading the previous block if it's lagging
            wait_count = 0
            while shm.buf[FLAG_OFFSET] == 1:
                if wait_count == 0:
                    print("   ⏳ Waiting for C++ parser to clear the memory flag...")
                time.sleep(0.01)
                wait_count += 1
                
            if data_size_bytes > (SHM_SIZE - DATA_OFFSET):
                print(f"   ❌ ERROR: Block is {data_size_bytes} bytes, exceeding our {SHM_SIZE} byte SHM limit!")
            else:
                # Pack the 8-byte integer size (little-endian) into offset 1-8
                shm.buf[SIZE_OFFSET:DATA_OFFSET] = data_size_bytes.to_bytes(8, 'little')
                
                # Drop the raw JSON bytes directly into the data payload zone
                shm.buf[DATA_OFFSET:DATA_OFFSET + data_size_bytes] = raw_json_bytes
                
                # Flip the flag to 1 so C++ knows data is ready
                shm.buf[FLAG_OFFSET] = 1
                print("   💾 Written to Shared Memory. C++ is clear to read!")

            # --- 5. Break for 7 seconds ---
            print("   ⏱️  Sleeping for 7 seconds...\n")
            time.sleep(7)

    except KeyboardInterrupt:
        print("\n🛑 Stopped by user.")
    except Exception as e:
        print(f"\n🚨 An error occurred: {e}")
    finally:
        # Clean up the shared memory when the script closes
        shm.close()
        shm.unlink()
        print("🧹 Cleaned up shared memory.")

if __name__ == "__main__":
    main()