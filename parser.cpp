#include <iostream>
#include <fstream>
#include <string_view>
#include <string>
#include <vector>
#include <cstdint>
#include <cstring>
#include <thread>
#include <chrono>
#include <unordered_map>
#include <unordered_set>

// Linux/POSIX Shared Memory
#include <sys/mman.h>
#include <sys/stat.h>
#include <fcntl.h>
#include <unistd.h>
/*
 g++ -O3 -march=native -std=c++17 parser.cpp simdjson.cpp -o simd_parser -lxxhash -larrow -larrow_flight -lcurl -lrt -pthread
*/
// HTTP Client & JSON
#include <curl/curl.h>
#include <nlohmann/json.hpp>

// High-Performance Parsing & Hashing
#include "simdjson.h"
#define XXH_STATIC_LINKING_ONLY
#include <xxhash.h>

// Apache Arrow & Flight
#include <arrow/api.h>
#include <arrow/flight/api.h>

using json = nlohmann::json;

// ------------------------------------------------------------------
// CONFIGURATION & GLOBAL STATE
// ------------------------------------------------------------------
const char* SHM_NAME = "/solana_json_shm";
const size_t SHM_SIZE = 15 * 1024 * 1024; // 15MB

const std::string PROXY_NAME = "proxy1";
const std::string POOL_SERVER_URL = "http://20.219.142.19:8080/new_pools";
const std::string FLIGHT_SERVER_URI = "grpc://20.219.142.19:8815";

std::unordered_set<uint64_t> base_and_quote_set;

struct TokenBalance {
    std::string pre;
    std::string post;
};

uint64_t calculateHash(const std::string_view& s) {
    return XXH3_64bits(s.data(), s.length());
}

// ------------------------------------------------------------------
// HTTP POLLING LOGIC
// ------------------------------------------------------------------
size_t WriteCallback(void* contents, size_t size, size_t nmemb, void* userp) {
    ((std::string*)userp)->append((char*)contents, size * nmemb);
    return size * nmemb;
}

void check_new_pools() {
    CURL* curl = curl_easy_init();
    if (curl) {
        std::string readBuffer;
        struct curl_slist* headers = NULL;
        std::string header_val = "X-Machine-Name: " + PROXY_NAME;
        headers = curl_slist_append(headers, header_val.c_str());

        curl_easy_setopt(curl, CURLOPT_URL, POOL_SERVER_URL.c_str());
        curl_easy_setopt(curl, CURLOPT_HTTPHEADER, headers);
        curl_easy_setopt(curl, CURLOPT_WRITEFUNCTION, WriteCallback);
        curl_easy_setopt(curl, CURLOPT_WRITEDATA, &readBuffer);
        curl_easy_setopt(curl, CURLOPT_TIMEOUT_MS, 500L);

        CURLcode res = curl_easy_perform(curl);

        if (res == CURLE_OK && !readBuffer.empty()) {
            try {
                auto j = json::parse(readBuffer);
                if (j.is_array() && !j.empty()) {
                    int new_pools_added = 0;
                    for (const auto& item : j) {
                        std::string base_v = item.value("base_vault", "");
                        std::string quote_v = item.value("quote_vault", "");
                        if (!base_v.empty() && !quote_v.empty()) {
                            base_and_quote_set.insert(calculateHash(base_v));
                            base_and_quote_set.insert(calculateHash(quote_v));
                            new_pools_added++;
                        }
                    }
                    std::cout << "[POOLS] Added " << new_pools_added << " new pool(s). Total watched addresses: " << base_and_quote_set.size() << std::endl;
                }
            } catch (...) {}
        } else if (res != CURLE_OK) {
            std::cout << "[POOLS] HTTP poll failed: " << curl_easy_strerror(res) << std::endl;
        }
        curl_slist_free_all(headers);
        curl_easy_cleanup(curl);
    }
}

void load_initial_hot_addresses(const char* filepath) {
    std::ifstream file(filepath);
    if (!file.is_open()) return;
    std::string line;
    int count = 0;
    while (std::getline(file, line)) {
        if (!line.empty()) {
            base_and_quote_set.insert(calculateHash(line));
            count++;
        }
    }
    std::cout << "[INIT] Loaded " << count << " hot addresses from file. Total watched: " << base_and_quote_set.size() << std::endl;
}

// ------------------------------------------------------------------
// MAIN PIPELINE
// ------------------------------------------------------------------
int main(int argc, char *argv[]) {
    curl_global_init(CURL_GLOBAL_ALL);
    if (argc >= 2) {
        std::cout << "Loading initial hot addresses from: " << argv[1] << std::endl;
        load_initial_hot_addresses(argv[1]);
    }

    int shm_fd = shm_open(SHM_NAME, O_RDWR, 0666);
    if (shm_fd == -1) return 1;
    void* ptr = mmap(0, SHM_SIZE, PROT_READ | PROT_WRITE, MAP_SHARED, shm_fd, 0);
    if (ptr == MAP_FAILED) return 1;

    uint8_t* buffer = static_cast<uint8_t*>(ptr);
    std::cout << "✅ Consumer Attached. Polling...\n";

    simdjson::ondemand::parser parser;
    auto schema = arrow::schema({
        arrow::field("wallet", arrow::utf8()),
        arrow::field("signature", arrow::utf8()),
        arrow::field("mint", arrow::utf8()),
        arrow::field("signer", arrow::utf8()),
        arrow::field("pre_balance", arrow::utf8()),
        arrow::field("post_balance", arrow::utf8())
    });

    auto last_http_check = std::chrono::steady_clock::now();
    uint64_t total_blocks_processed = 0;

    while (true) {
        auto now = std::chrono::steady_clock::now();
        if (std::chrono::duration_cast<std::chrono::seconds>(now - last_http_check).count() >= 1) {
            check_new_pools();
            last_http_check = now;
        }

        if (buffer[0] == 1) {
            uint64_t data_size;
            std::memcpy(&data_size, buffer + 1, sizeof(uint64_t));

            if (data_size > 0 && data_size <= (SHM_SIZE - 9)) {
                total_blocks_processed++;
                auto job_start_time = std::chrono::high_resolution_clock::now();
                uint8_t* json_payload_ptr = buffer + 9;

                std::cout << "\n========================================" << std::endl;
                std::cout << "[BLOCK #" << total_blocks_processed << "] New payload received. Size: " << data_size << " bytes." << std::endl;

                // Timestamp extraction
                std::string block_time_str = "0";
                std::string_view raw_json(reinterpret_cast<const char*>(json_payload_ptr), data_size);
                size_t bt_pos = raw_json.rfind("\"blockTime\":");
                if (bt_pos != std::string_view::npos) {
                    size_t val_start = bt_pos + 12;
                    while (val_start < raw_json.length() && (raw_json[val_start] == ' ' || raw_json[val_start] == ':')) val_start++;
                    size_t val_end = val_start;
                    while (val_end < raw_json.length() && raw_json[val_end] >= '0' && raw_json[val_end] <= '9') val_end++;
                    block_time_str = std::string(raw_json.substr(val_start, val_end - val_start));
                }

                std::cout << "[BLOCK #" << total_blocks_processed << "] Block time: " << block_time_str << std::endl;

                auto json_view = simdjson::padded_string_view(
                    reinterpret_cast<const char*>(json_payload_ptr), data_size, SHM_SIZE - 9
                );

                simdjson::ondemand::document doc;
                auto error = parser.iterate(json_view).get(doc);

                if (!error) {
                    arrow::StringBuilder wallet_builder, sig_builder, mint_builder, signer_builder, pre_builder, post_builder;

                    simdjson::ondemand::object root_result;
                    if (!doc["result"].get(root_result)) {
                        simdjson::ondemand::array transactions;
                        bool found_txs = false;

                        for (auto field : root_result) {
                            std::string_view root_key = field.unescaped_key();
                            if (root_key == "transactions") {
                                if (!field.value().get(transactions)) found_txs = true;
                                break;
                            }
                        }

                        if (found_txs) {
                            int total_txs = 0;
                            int failed_txs = 0;
                            int matched_txs = 0;
                            int skipped_txs = 0;

                            for (auto tx : transactions) {
                                total_txs++;
                                bool tx_failed = false;
                                std::string signature = "", signer = "";

                                // TWO-PASS DATA HOLDERS
                                std::vector<std::string> base_keys;
                                std::vector<std::string> writable_addrs;
                                std::vector<std::string> readonly_addrs;
                                std::unordered_map<int, std::unordered_map<std::string, TokenBalance>> balances_map;

                                simdjson::ondemand::object tx_obj;
                                if (tx.get(tx_obj)) continue;

                                // --- PASS 1: EXTRACT EVERYTHING BLINDLY ---
                                for (auto top_field : tx_obj) {
                                    std::string_view top_key = top_field.unescaped_key();

                                    if (top_key == "transaction") {
                                        simdjson::ondemand::object inner_tx;
                                        if (!top_field.value().get(inner_tx)) {
                                            for (auto t_field : inner_tx) {
                                                std::string_view t_key = t_field.unescaped_key();

                                                if (t_key == "signatures") {
                                                    simdjson::ondemand::array sigs;
                                                    if (!t_field.value().get(sigs)) {
                                                        for (auto s : sigs) {
                                                            std::string_view sig_str;
                                                            if (!s.get(sig_str) && signature.empty()) signature = std::string(sig_str);
                                                        }
                                                    }
                                                } else if (t_key == "message") {
                                                    simdjson::ondemand::object msg;
                                                    if (!t_field.value().get(msg)) {
                                                        for (auto m_field : msg) {
                                                            std::string_view msg_key = m_field.unescaped_key();
                                                            if (msg_key == "accountKeys") {
                                                                simdjson::ondemand::array keys;
                                                                if (!m_field.value().get(keys)) {
                                                                    for (auto k : keys) {
                                                                        std::string_view key_str;
                                                                        if (!k.get(key_str)) {
                                                                            if (base_keys.empty()) signer = std::string(key_str);
                                                                            base_keys.push_back(std::string(key_str));
                                                                        }
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                    else if (top_key == "meta") {
                                        simdjson::ondemand::object meta;
                                        if (!top_field.value().get(meta)) {
                                            for (auto m_field : meta) {
                                                std::string_view m_key = m_field.unescaped_key();

                                                if (m_key == "err" && !m_field.value().is_null()) {
                                                    tx_failed = true;
                                                }
                                                else if (m_key == "loadedAddresses") {
                                                    simdjson::ondemand::object loaded;
                                                    if (!m_field.value().get(loaded)) {
                                                        for (auto l_field : loaded) {
                                                            std::string_view l_key = l_field.unescaped_key();
                                                            simdjson::ondemand::array addrs;
                                                            if (!l_field.value().get(addrs)) {
                                                                for (auto addr : addrs) {
                                                                    std::string_view addr_str;
                                                                    if (!addr.get(addr_str)) {
                                                                        if (l_key == "writable") writable_addrs.push_back(std::string(addr_str));
                                                                        else if (l_key == "readonly") readonly_addrs.push_back(std::string(addr_str));
                                                                    }
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                                else if (m_key == "preTokenBalances" || m_key == "postTokenBalances") {
                                                    bool is_pre = (m_key == "preTokenBalances");
                                                    simdjson::ondemand::array bals;
                                                    if (!m_field.value().get(bals)) {
                                                        for (auto tb : bals) {
                                                            simdjson::ondemand::object tb_obj;
                                                            if (!tb.get(tb_obj)) {
                                                                int acct_idx = -1;
                                                                std::string mint = "", ui_amount = "";
                                                                for (auto tb_field : tb_obj) {
                                                                    std::string_view tb_key = tb_field.unescaped_key();
                                                                    if (tb_key == "accountIndex") {
                                                                        int64_t temp_idx;
                                                                        if (!tb_field.value().get(temp_idx)) acct_idx = temp_idx;
                                                                    }
                                                                    else if (tb_key == "mint") {
                                                                        std::string_view m;
                                                                        if (!tb_field.value().get(m)) mint = std::string(m);
                                                                    } else if (tb_key == "uiTokenAmount") {
                                                                        simdjson::ondemand::object ui;
                                                                        if (!tb_field.value().get(ui)) {
                                                                            for (auto ui_f : ui) {
                                                                                std::string_view ui_key = ui_f.unescaped_key();
                                                                                if (ui_key == "uiAmountString") {
                                                                                    std::string_view amt;
                                                                                    if (!ui_f.value().get(amt)) ui_amount = std::string(amt);
                                                                                }
                                                                            }
                                                                        }
                                                                    }
                                                                }
                                                                if (acct_idx != -1 && !mint.empty()) {
                                                                    if (is_pre) balances_map[acct_idx][mint].pre = ui_amount;
                                                                    else balances_map[acct_idx][mint].post = ui_amount;
                                                                }
                                                            }
                                                        }
                                                    }
                                                }
                                            }
                                        }
                                    }
                                }

                                // --- PASS 2: ASSEMBLE AND EVALUATE ---
                                if (tx_failed) {
                                    failed_txs++;
                                } else {
                                    // Assemble final sequential account map identically to Solana VM
                                    std::vector<std::string> final_account_map = base_keys;
                                    final_account_map.insert(final_account_map.end(), writable_addrs.begin(), writable_addrs.end());
                                    final_account_map.insert(final_account_map.end(), readonly_addrs.begin(), readonly_addrs.end());

                                    bool tx_matched = false;
                                    // Match extracted balances against the fully populated map
                                    for (const auto& [acct_idx, mints] : balances_map) {
                                        if (acct_idx < 0 || acct_idx >= final_account_map.size()) continue;

                                        std::string target_wallet = final_account_map[acct_idx];

                                        // THIS is where the magic happens. We only append if target_wallet matches x.txt
                                        if (base_and_quote_set.count(calculateHash(target_wallet)) > 0) {
                                            tx_matched = true;
                                            for (const auto& [mint, bal] : mints) {
                                                if (!bal.pre.empty() || !bal.post.empty()) {
                                              //      std::cout << "  [MATCH] sig=" << signature.substr(0, 16) << "... wallet=" << target_wallet.substr(0, 16) << "... mint=" << mint.substr(0, 16) << "... pre=" << (bal.pre.empty() ? "null" : bal.pre) << " post=" << (bal.post.empty() ? "null" : bal.post) << std::endl;
                                                    ARROW_UNUSED(wallet_builder.Append(target_wallet));
                                                    ARROW_UNUSED(sig_builder.Append(signature));
                                                    ARROW_UNUSED(mint_builder.Append(mint));
                                                    ARROW_UNUSED(signer_builder.Append(signer));
                                                    if (bal.pre.empty()) ARROW_UNUSED(pre_builder.AppendNull()); else ARROW_UNUSED(pre_builder.Append(bal.pre));
                                                    if (bal.post.empty()) ARROW_UNUSED(post_builder.AppendNull()); else ARROW_UNUSED(post_builder.Append(bal.post));
                                                }
                                            }
                                        }
                                    }
                                    if (tx_matched) matched_txs++;
                                    else skipped_txs++;
                                }
                            }

                            std::cout << "[BLOCK #" << total_blocks_processed << "] Parse summary:" << std::endl;
                            std::cout << "  Total txs seen  : " << total_txs << std::endl;
                            std::cout << "  Failed (skipped): " << failed_txs << std::endl;
                            std::cout << "  No match        : " << skipped_txs << std::endl;
                            std::cout << "  Matched         : " << matched_txs << std::endl;
                        } else {
                            std::cout << "[BLOCK #" << total_blocks_processed << "] ⚠️  No 'transactions' array found in result." << std::endl;
                        }
                    } else {
                        std::cout << "[BLOCK #" << total_blocks_processed << "] ⚠️  No 'result' field in document." << std::endl;
                    }

                    // --- FLUSH TO FLIGHT ---
                    int64_t num_rows = wallet_builder.length();
                    if (num_rows > 0) {
                        auto w_arr = wallet_builder.Finish().ValueOrDie();
                        auto sig_arr = sig_builder.Finish().ValueOrDie();
                        auto m_arr = mint_builder.Finish().ValueOrDie();
                        auto s_arr = signer_builder.Finish().ValueOrDie();
                        auto pre_arr = pre_builder.Finish().ValueOrDie();
                        auto post_arr = post_builder.Finish().ValueOrDie();

                        std::shared_ptr<arrow::RecordBatch> batch = arrow::RecordBatch::Make(
                            schema, num_rows,
                            { w_arr, sig_arr, m_arr, s_arr, pre_arr, post_arr }
                        );

                        std::cout << "[FLIGHT] Connecting to " << FLIGHT_SERVER_URI << " ..." << std::endl;
                        auto location = arrow::flight::Location::Parse(FLIGHT_SERVER_URI).ValueOrDie();
                        auto client = arrow::flight::FlightClient::Connect(location).ValueOrDie();
                        auto descriptor = arrow::flight::FlightDescriptor::Path({"solana_pool_data"});
                        auto doput_result = client->DoPut(arrow::flight::FlightCallOptions(), descriptor, schema).ValueOrDie();

                        std::string meta_payload = "timestamp:" + block_time_str;
                        auto meta_buffer = arrow::Buffer::FromString(meta_payload);

                        ARROW_UNUSED(doput_result.writer->WriteWithMetadata(*batch, meta_buffer));
                        ARROW_UNUSED(doput_result.writer->Close());

                        std::cout << "🚀 [FLIGHT] Sent " << num_rows << " rows | " << num_rows << " target balance(s) to Flight!" << std::endl;
                    } else {
                        std::cout << "[FLIGHT] No matching rows to send. Skipping Flight write." << std::endl;
                    }
                } else {
                    std::cout << "[BLOCK #" << total_blocks_processed << "] ❌ simdjson parse error on payload." << std::endl;
                }

                auto job_end_time = std::chrono::high_resolution_clock::now();
                std::chrono::duration<double, std::milli> elapsed = job_end_time - job_start_time;
                std::cout << "[BLOCK #" << total_blocks_processed << "] ✅ Done in " << elapsed.count() << " ms." << std::endl;
                std::cout << "========================================\n" << std::endl;
            }
            buffer[0] = 0;
        }
        std::this_thread::sleep_for(std::chrono::microseconds(500));
    }

    munmap(ptr, SHM_SIZE);
    curl_global_cleanup();
    close(shm_fd);
    return 0;
}