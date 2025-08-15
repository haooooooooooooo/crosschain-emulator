package client

import (
	"blockEmulator/client/client_log"
	"blockEmulator/core"
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/utils"
	"encoding/json"
	"log"
	"math/big"
	"net"
	"sync"
)

// "Client" is a light-weight client, like a wallet.
type Client struct {
	ipAddr        string
	addr2ShardMap map[string]uint64
	clog          client_log.ClientLog
	// tcplisten about
	tcpln       net.Listener
	tcpPoolLock sync.Mutex
	tcpStop     bool
}

func NewClient(_ip string) *Client {
	return &Client{
		ipAddr:        _ip,
		addr2ShardMap: make(map[string]uint64),
		clog:          *client_log.NewClientLog(),
		tcpStop:       false,
	}
}

func clientGenerateTx() *core.Transaction {
	val, ok := new(big.Int).SetString("185184631", 10)
	if !ok {
		log.Panic("new int failed\n")
	}
	return core.NewTransaction("23156132", "432144121", val, 1351)
}

func (c *Client) GetAddr2ShardMap(key string) uint64 {
	if val, ok := c.addr2ShardMap[key]; ok {
		return val
	}
	return uint64(utils.Addr2Shard(key))
}

func (c *Client) SetAddr2ShardMap(key string, val uint64) {
	c.addr2ShardMap[key] = val
}

// Client send a transaction to workers after judging where the transaction should be allocated.
// This func support static sharding only now.
func (c *Client) SendTx2Worker() {
	tx := clientGenerateTx()
	// judge the shard
	sid := c.GetAddr2ShardMap(tx.Sender)

	// encode message
	cts := &message.ClientTxSend{
		Tx:       tx,
		ClientIp: c.ipAddr,
	}
	ctsByte, err := json.Marshal(cts)
	if err != nil {
		log.Panic(err)
	}
	send_msg := message.MergeMessage(message.CClientTxSend, ctsByte)

	// send message
	networks.TcpDial(send_msg, params.IPmap_nodeTable[params.ChainNo][sid][0])

	c.clog.Clog.Printf("This transaction is sent")
}

// Client send a request to workers.
// This request wants to get a proof for a certain transaction.
func (c *Client) SendTxProofRequest2Worker() {
	tx := clientGenerateTx()
	// judge the shard
	sid := c.GetAddr2ShardMap(tx.Recipient)

	// encode message
	crtxp := &message.ClientRequestTxProof{
		TxHash:   tx.TxHash,
		ClientIp: c.ipAddr,
	}
	crtxpByte, err := json.Marshal(crtxp)
	if err != nil {
		log.Panic(err)
	}
	send_msg := message.MergeMessage(message.CClientRequestTxProof, crtxpByte)

	// send message
	networks.TcpDial(send_msg, params.IPmap_nodeTable[params.ChainNo][sid][0])

	c.clog.Clog.Printf("This tx proof request is sent")
}

// send a account state request to worker
func (c *Client) SendAccountStateRequest2Worker(accountAddr string) {
	// judge the shard
	sid := c.GetAddr2ShardMap(accountAddr)

	// encode message
	cras := &message.ClientRequestAccountState{
		AccountAddr: accountAddr,
		ClientIp:    c.ipAddr,
	}
	crasByte, err := json.Marshal(cras)
	if err != nil {
		log.Panic(err)
	}
	send_msg := message.MergeMessage(message.CClientRequestAccountState, crasByte)

	// send message
	networks.TcpDial(send_msg, params.IPmap_nodeTable[params.ChainNo][sid][0])

	c.clog.Clog.Printf("This account state request is sent")
}
