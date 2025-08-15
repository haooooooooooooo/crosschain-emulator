package PoW

import (
	"blockEmulator/params"
	"crypto/sha256"
	"encoding/hex"
	"fmt"
	"math/rand"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
)

const (
	targetPrefix = "000000"
)

func calculateHash(data string) string {
	hash := sha256.Sum256([]byte(data))
	return hex.EncodeToString(hash[:])
}

func findNonce(targetPrefix string, wg *sync.WaitGroup, done *atomic.Bool) {
	for {
		nonce := strconv.Itoa(rand.Int())
		hash := calculateHash(nonce)

		if done.Load() == false && strings.HasPrefix(hash, targetPrefix) {
			done.Store(true)
			fmt.Println("Nonce:", nonce, "Hash:", hash)
			wg.Done()
			return
		}
		if done.Load() == true {
			return
		}
	}
}

func Mine() {
	target := strings.Repeat("0", len(targetPrefix))

	var wg sync.WaitGroup
	wg.Add(1)

	done := &atomic.Bool{}
	done.Store(false)

	for i := 0; i < params.NodesInShard; i++ {
		go findNonce(target, &wg, done)
	}

	wg.Wait()
}
