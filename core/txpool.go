// the define and some operation of txpool

package core

import (
	"blockEmulator/ccHandler"
	"blockEmulator/params"
	"blockEmulator/utils"
	"sync"
	"sync/atomic"
	"time"
)

type TxPool struct {
	TxQueue   []*Transaction            // transaction Queue
	RelayPool map[uint64][]*Transaction //designed for sharded blockchain, from Monoxide
	lock      sync.Mutex
	// The pending list is ignored
	cl *ccHandler.CrosschainLog
}

func NewTxPool(sid uint64) *TxPool {
	return &TxPool{
		TxQueue:   make([]*Transaction, 0),
		RelayPool: make(map[uint64][]*Transaction),
		cl:        ccHandler.NewCrossChainLog(sid, uint64(100), "./log/txpool_log"),
	}
}

// Add a transaction to the pool (consider the queue only)
func (txpool *TxPool) AddTx2Pool(tx *Transaction) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()

	// set time stamps
	if tx.IsCCTx {
		switch tx.CCTxStatus {
		case IsLock:
			tx.Time.SetTInjectSrc(time.Now())
		case IsMint:
			tx.Time.SetTInjectDst(time.Now())
		}
	} else {
		tx.Time.SetTInjectSrc(time.Now())
	}

	txpool.TxQueue = append(txpool.TxQueue, tx)
}

// Add a list of transactions to the pool
func (txpool *TxPool) AddTxs2Pool(txs []*Transaction) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	for _, tx := range txs {

		// set time stamps
		if tx.IsCCTx {
			switch tx.CCTxStatus {
			case IsLock:
				tx.Time.SetTInjectSrc(time.Now())
			case IsMint:
				tx.Time.SetTInjectDst(time.Now())
			}
		} else {
			tx.Time.SetTInjectSrc(time.Now())
		}

		txpool.TxQueue = append(txpool.TxQueue, tx)
	}
}

// add transactions into the pool head
func (txpool *TxPool) AddTxs2Pool_Head(tx []*Transaction) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txpool.TxQueue = append(tx, txpool.TxQueue...)
}

var no atomic.Uint64

// Pack transactions for a proposal
func (txpool *TxPool) PackTxs(max_txs uint64) []*Transaction {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txNum := max_txs
	if uint64(len(txpool.TxQueue)) < txNum {
		txNum = uint64(len(txpool.TxQueue))
	}
	txs_Packed := txpool.TxQueue[:txNum]
	txpool.TxQueue = txpool.TxQueue[txNum:]
	return txs_Packed
}

func (txpool *TxPool) HandleTxs(txs []*Transaction) map[string][]*CCTransaction {
	dstIPs2Txs, dstIPs2CCTxs := make(map[string][]*CCTransaction), make(map[string][]*CCTransaction)

	for _, tx := range txs {
		srcSid := utils.Addr2Shard(tx.Sender)
		dstSid := srcSid % (len(params.IPmap_nodeTable[1^params.ChainNo]) - 2)
		dstIP := params.IPmap_nodeTable[1^params.ChainNo][params.DeciderShard][1]

		cctx := NewCCTx(no.Load(), srcSid, dstSid, tx)
		no.Add(1)

		dstIPs2Txs[dstIP] = append(dstIPs2Txs[dstIP], cctx)
	}

	for dstIP, cctxs := range dstIPs2Txs {
		pendingCCTxs2send, pendingCCTxs2verify := make([]*CCTransaction, 0), make([]*CCTransaction, 0)
		cctxnum, notcctxnum := 0, 0
		for _, cctx := range cctxs {
			if !cctx.CCTxBody.IsCCTx {
				notcctxnum++
				continue
			}
			cctxnum++
			if cctx.CCTxBody.CCTxStatus == IsLock {
				cctx.CCTxBody.CCTxStatus = IsMint
				pendingCCTxs2send = append(pendingCCTxs2send, cctx)
			} else {
				pendingCCTxs2verify = append(pendingCCTxs2verify, cctx)
			}
		}
		txpool.cl.CCLog.Println("txnum:", len(cctxs), "not cctx num:", notcctxnum, "number of cctx:", cctxnum, " send num:", len(pendingCCTxs2send), " verify num:", len(pendingCCTxs2verify))
		dstIPs2CCTxs[dstIP] = pendingCCTxs2send
		txpool.cl.CCLog.Println("All succeed!")
	}

	return dstIPs2CCTxs
}

// Relay transactions
func (txpool *TxPool) AddRelayTx(tx *Transaction, shardID uint64) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	_, ok := txpool.RelayPool[shardID]
	if !ok {
		txpool.RelayPool[shardID] = make([]*Transaction, 0)
	}
	txpool.RelayPool[shardID] = append(txpool.RelayPool[shardID], tx)
}

// txpool get locked
func (txpool *TxPool) GetLocked() {
	txpool.lock.Lock()
}

// txpool get unlocked
func (txpool *TxPool) GetUnlocked() {
	txpool.lock.Unlock()
}

// get the length of tx queue
func (txpool *TxPool) GetTxQueueLen() int {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	return len(txpool.TxQueue)
}

// get the length of ClearRelayPool
func (txpool *TxPool) ClearRelayPool() {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txpool.RelayPool = nil
}

// abort ! Pack relay transactions from relay pool
func (txpool *TxPool) PackRelayTxs(shardID, minRelaySize, maxRelaySize uint64) ([]*Transaction, bool) {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	if _, ok := txpool.RelayPool[shardID]; !ok {
		return nil, false
	}
	if len(txpool.RelayPool[shardID]) < int(minRelaySize) {
		return nil, false
	}
	txNum := maxRelaySize
	if uint64(len(txpool.RelayPool[shardID])) < txNum {
		txNum = uint64(len(txpool.RelayPool[shardID]))
	}
	relayTxPacked := txpool.RelayPool[shardID][:txNum]
	txpool.RelayPool[shardID] = txpool.RelayPool[shardID][txNum:]
	return relayTxPacked, true
}

// abort ! Transfer transactions when re-sharding
func (txpool *TxPool) TransferTxs(addr utils.Address) []*Transaction {
	txpool.lock.Lock()
	defer txpool.lock.Unlock()
	txTransfered := make([]*Transaction, 0)
	newTxQueue := make([]*Transaction, 0)
	for _, tx := range txpool.TxQueue {
		if tx.Sender == addr {
			txTransfered = append(txTransfered, tx)
		} else {
			newTxQueue = append(newTxQueue, tx)
		}
	}
	newRelayPool := make(map[uint64][]*Transaction)
	for shardID, shardPool := range txpool.RelayPool {
		for _, tx := range shardPool {
			if tx.Sender == addr {
				txTransfered = append(txTransfered, tx)
			} else {
				if _, ok := newRelayPool[shardID]; !ok {
					newRelayPool[shardID] = make([]*Transaction, 0)
				}
				newRelayPool[shardID] = append(newRelayPool[shardID], tx)
			}
		}
	}
	txpool.TxQueue = newTxQueue
	txpool.RelayPool = newRelayPool
	return txTransfered
}
