package pbft_all

import (
	"blockEmulator/PoS"
	"blockEmulator/PoW"
	"blockEmulator/ccHandler"
	"blockEmulator/core"
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/shard"
	"encoding/json"
	"fmt"
	"log"
	"strconv"
	"time"
)

// this func is only invoked by main node
func (p *PbftConsensusNode) Propose() {
	if p.view != p.NodeID {
		return
	}
	for {
		select {
		case <-p.pStop:
			p.pl.Plog.Printf("S%dN%d stop...\n", p.ShardID, p.NodeID)
			return
		default:
		}
		time.Sleep(time.Duration(int64(p.pbftChainConfig.BlockInterval)) * time.Millisecond)

		p.sequenceLock.Lock()
		p.pl.Plog.Printf("S%dN%d get sequenceLock locked, now trying to propose...\n", p.ShardID, p.NodeID)
		// propose
		// implement interface to generate propose
		_, r := p.ihm.HandleinPropose()

		digest := getDigest(r)
		p.requestPool[string(digest)] = r
		p.pl.Plog.Printf("S%dN%d put the request into the pool ...\n", p.ShardID, p.NodeID)

		ppmsg := message.PrePrepare{
			RequestMsg: r,
			Digest:     digest,
			SeqID:      p.sequenceID,
		}
		p.height2Digest[p.sequenceID] = string(digest)
		// marshal and broadcast
		ppbyte, err := json.Marshal(ppmsg)
		if err != nil {
			log.Panic()
		}
		msg_send := message.MergeMessage(message.CPrePrepare, ppbyte)
		networks.Broadcast(p.RunningNode.IPaddr, p.getNeighborNodes(), msg_send)
	}
}

func (p *PbftConsensusNode) handlePrePrepare(content []byte) {
	p.RunningNode.PrintNode()
	fmt.Println("received the PrePrepare ...")
	// decode the message
	ppmsg := new(message.PrePrepare)
	err := json.Unmarshal(content, ppmsg)
	if err != nil {
		log.Panic(err)
	}
	flag := false
	if digest := getDigest(ppmsg.RequestMsg); string(digest) != string(ppmsg.Digest) {
		p.pl.Plog.Printf("S%dN%d : the digest is not consistent, so refuse to prepare. \n", p.ShardID, p.NodeID)
	} else if p.sequenceID < ppmsg.SeqID {
		p.requestPool[string(getDigest(ppmsg.RequestMsg))] = ppmsg.RequestMsg
		p.height2Digest[ppmsg.SeqID] = string(getDigest(ppmsg.RequestMsg))
		p.pl.Plog.Printf("S%dN%d : the Sequence id is not consistent, so refuse to prepare. \n", p.ShardID, p.NodeID)
	} else {
		// do your operation in this interface
		flag = p.ihm.HandleinPrePrepare(ppmsg)
		p.requestPool[string(getDigest(ppmsg.RequestMsg))] = ppmsg.RequestMsg
		p.height2Digest[ppmsg.SeqID] = string(getDigest(ppmsg.RequestMsg))
	}
	// if the message is true, broadcast the prepare message
	if flag {
		pre := message.Prepare{
			Digest:     ppmsg.Digest,
			SeqID:      ppmsg.SeqID,
			SenderNode: p.RunningNode,
		}
		prepareByte, err := json.Marshal(pre)
		if err != nil {
			log.Panic()
		}
		// broadcast
		msg_send := message.MergeMessage(message.CPrepare, prepareByte)
		networks.Broadcast(p.RunningNode.IPaddr, p.getNeighborNodes(), msg_send)
		p.pl.Plog.Printf("S%dN%d : has broadcast the prepare message \n", p.ShardID, p.NodeID)
	}
}

func (p *PbftConsensusNode) handlePrepare(content []byte) {
	p.pl.Plog.Printf("S%dN%d : received the Prepare ...\n", p.ShardID, p.NodeID)
	// decode the message
	pmsg := new(message.Prepare)
	err := json.Unmarshal(content, pmsg)
	if err != nil {
		log.Panic(err)
	}

	if _, ok := p.requestPool[string(pmsg.Digest)]; !ok {
		p.pl.Plog.Printf("S%dN%d : doesn't have the digest in the requst pool, refuse to commit\n", p.ShardID, p.NodeID)
	} else if p.sequenceID < pmsg.SeqID {
		p.pl.Plog.Printf("S%dN%d : inconsistent sequence ID, refuse to commit\n", p.ShardID, p.NodeID)
	} else {
		// if needed more operations, implement interfaces
		p.ihm.HandleinPrepare(pmsg)

		p.set2DMap(true, string(pmsg.Digest), pmsg.SenderNode)
		cnt := 0
		for range p.cntPrepareConfirm[string(pmsg.Digest)] {
			cnt++
		}
		// the main node will not send the prepare message
		specifiedcnt := int(2 * p.malicious_nums)
		if p.NodeID != p.view {
			specifiedcnt -= 1
		}

		// if the node has received 2f messages (itself included), and it haven't committed, then it commit
		p.lock.Lock()
		defer p.lock.Unlock()
		if cnt >= specifiedcnt && !p.isCommitBordcast[string(pmsg.Digest)] {
			p.pl.Plog.Printf("S%dN%d : is going to commit\n", p.ShardID, p.NodeID)
			// generate commit and broadcast
			c := message.Commit{
				Digest:     pmsg.Digest,
				SeqID:      pmsg.SeqID,
				SenderNode: p.RunningNode,
			}
			commitByte, err := json.Marshal(c)
			if err != nil {
				log.Panic()
			}
			msg_send := message.MergeMessage(message.CCommit, commitByte)
			networks.Broadcast(p.RunningNode.IPaddr, p.getNeighborNodes(), msg_send)
			p.isCommitBordcast[string(pmsg.Digest)] = true
			p.pl.Plog.Printf("S%dN%d : commit is broadcast\n", p.ShardID, p.NodeID)
		}
	}
}

func (p *PbftConsensusNode) handleCommit(content []byte) {
	// decode the message
	cmsg := new(message.Commit)
	err := json.Unmarshal(content, cmsg)
	if err != nil {
		log.Panic(err)
	}
	p.pl.Plog.Printf("S%dN%d received the Commit from ...%d\n", p.ShardID, p.NodeID, cmsg.SenderNode.NodeID)
	p.set2DMap(false, string(cmsg.Digest), cmsg.SenderNode)
	cnt := 0
	for range p.cntCommitConfirm[string(cmsg.Digest)] {
		cnt++
	}

	p.lock.Lock()
	defer p.lock.Unlock()
	// the main node will not send the prepare message
	required_cnt := int(2 * p.malicious_nums)
	if cnt >= required_cnt && !p.isReply[string(cmsg.Digest)] {
		p.pl.Plog.Printf("S%dN%d : has received 2f + 1 commits ... \n", p.ShardID, p.NodeID)
		// if this node is left behind, so it need to requst blocks
		if _, ok := p.requestPool[string(cmsg.Digest)]; !ok {
			p.isReply[string(cmsg.Digest)] = true
			p.askForLock.Lock()
			// request the block
			sn := &shard.Node{
				NodeID:  p.view,
				ShardID: p.ShardID,
				IPaddr:  p.ip_nodeTable[p.ShardID][p.view],
			}
			orequest := message.RequestOldMessage{
				SeqStartHeight: p.sequenceID + 1,
				SeqEndHeight:   cmsg.SeqID,
				ServerNode:     sn,
				SenderNode:     p.RunningNode,
			}
			bromyte, err := json.Marshal(orequest)
			if err != nil {
				log.Panic()
			}

			p.pl.Plog.Printf("S%dN%d : is now requesting message (seq %d to %d) ... \n", p.ShardID, p.NodeID, orequest.SeqStartHeight, orequest.SeqEndHeight)
			msg_send := message.MergeMessage(message.CRequestOldrequest, bromyte)
			networks.TcpDial(msg_send, orequest.ServerNode.IPaddr)
		} else {
			// implement interface
			p.ihm.HandleinCommit(cmsg)
			p.isReply[string(cmsg.Digest)] = true
			p.pl.Plog.Printf("S%dN%d: this round of pbft %d is end \n", p.ShardID, p.NodeID, p.sequenceID)
			p.sequenceID += 1
		}

		// if this node is a main node, then unlock the sequencelock
		if p.NodeID == p.view {
			p.sequenceLock.Unlock()
			p.pl.Plog.Printf("S%dN%d get sequenceLock unlocked...\n", p.ShardID, p.NodeID)
		}
	}
}

// this func is only invoked by the main node,
// if the request is correct, the main node will send
// block back to the message sender.
// now this function can send both block and partition
func (p *PbftConsensusNode) handleRequestOldSeq(content []byte) {
	if p.view != p.NodeID {
		content = make([]byte, 0)
		return
	}

	rom := new(message.RequestOldMessage)
	err := json.Unmarshal(content, rom)
	if err != nil {
		log.Panic()
	}
	p.pl.Plog.Printf("S%dN%d : received the old message requst from ...", p.ShardID, p.NodeID)
	rom.SenderNode.PrintNode()

	oldR := make([]*message.Request, 0)
	for height := rom.SeqStartHeight; height <= rom.SeqEndHeight; height++ {
		if _, ok := p.height2Digest[height]; !ok {
			p.pl.Plog.Printf("S%dN%d : has no this digest to this height %d\n", p.ShardID, p.NodeID, height)
			break
		}
		if r, ok := p.requestPool[p.height2Digest[height]]; !ok {
			p.pl.Plog.Printf("S%dN%d : has no this message to this digest %d\n", p.ShardID, p.NodeID, height)
			break
		} else {
			oldR = append(oldR, r)
		}
	}
	p.pl.Plog.Printf("S%dN%d : has generated the message to be sent\n", p.ShardID, p.NodeID)

	p.ihm.HandleReqestforOldSeq(rom)

	// send the block back
	sb := message.SendOldMessage{
		SeqStartHeight: rom.SeqStartHeight,
		SeqEndHeight:   rom.SeqEndHeight,
		OldRequest:     oldR,
		SenderNode:     p.RunningNode,
	}
	sbByte, err := json.Marshal(sb)
	if err != nil {
		log.Panic()
	}
	msg_send := message.MergeMessage(message.CSendOldrequest, sbByte)
	networks.TcpDial(msg_send, rom.SenderNode.IPaddr)
	p.pl.Plog.Printf("S%dN%d : send blocks\n", p.ShardID, p.NodeID)
}

// node requst blocks and receive blocks from the main node
func (p *PbftConsensusNode) handleSendOldSeq(content []byte) {
	som := new(message.SendOldMessage)
	err := json.Unmarshal(content, som)
	if err != nil {
		log.Panic()
	}
	p.pl.Plog.Printf("S%dN%d : has received the SendOldMessage message\n", p.ShardID, p.NodeID)

	// implement interface for new consensus
	p.ihm.HandleforSequentialRequest(som)
	beginSeq := som.SeqStartHeight
	for idx, r := range som.OldRequest {
		p.requestPool[string(getDigest(r))] = r
		p.height2Digest[uint64(idx)+beginSeq] = string(getDigest(r))
		p.isReply[string(getDigest(r))] = true
		p.pl.Plog.Printf("this round of pbft %d is end \n", uint64(idx)+beginSeq)
	}
	p.sequenceID = som.SeqEndHeight + 1
	if rDigest, ok1 := p.height2Digest[p.sequenceID]; ok1 {
		if r, ok2 := p.requestPool[rDigest]; ok2 {
			ppmsg := &message.PrePrepare{
				RequestMsg: r,
				SeqID:      p.sequenceID,
				Digest:     getDigest(r),
			}
			flag := false
			flag = p.ihm.HandleinPrePrepare(ppmsg)
			if flag {
				pre := message.Prepare{
					Digest:     ppmsg.Digest,
					SeqID:      ppmsg.SeqID,
					SenderNode: p.RunningNode,
				}
				prepareByte, err := json.Marshal(pre)
				if err != nil {
					log.Panic()
				}
				// broadcast
				msg_send := message.MergeMessage(message.CPrepare, prepareByte)
				networks.Broadcast(p.RunningNode.IPaddr, p.getNeighborNodes(), msg_send)
				p.pl.Plog.Printf("S%dN%d : has broadcast the prepare message \n", p.ShardID, p.NodeID)
			}
		}
	}

	p.askForLock.Unlock()
}

func (p *PbftConsensusNode) handleBlockInBroker(block *core.Block, tPropose time.Time) {
	txExcuted := make([]*core.Transaction, 0)
	broker1Txs := make([]*core.Transaction, 0)
	broker2Txs := make([]*core.Transaction, 0)
	ccTxs := make([]*core.Transaction, 0)

	// generate block infos
	for _, tx := range block.Body {
		isInnerShardTx := tx.RawTxHash == nil
		isBroker1Tx := !isInnerShardTx && tx.Sender == tx.OriginalSender
		isBroker2Tx := !isInnerShardTx && tx.Recipient == tx.FinalRecipient
		isMintCCTx := tx.IsCCTx && tx.CCTxStatus == core.IsMint // 2024Jul17 记录跨链 Mint 交易

		if isBroker2Tx {
			broker2Txs = append(broker2Txs, tx)
		} else if isBroker1Tx {
			broker1Txs = append(broker1Txs, tx)
		} else {
			txExcuted = append(txExcuted, tx)
		}

		if isMintCCTx {
			ccTxs = append(ccTxs, tx)
		}
	}
	// send seqID
	for sid := uint64(0); sid < p.pbftChainConfig.ShardNums; sid++ {
		if sid == p.ShardID {
			continue
		}
		sii := message.SeqIDinfo{
			SenderShardID: p.ShardID,
			SenderSeq:     p.sequenceID,
		}
		sByte, err := json.Marshal(sii)
		if err != nil {
			log.Panic()
		}
		msg_send := message.MergeMessage(message.CSeqIDinfo, sByte)
		go networks.TcpDial(msg_send, p.ip_nodeTable[sid][0])
		p.pl.Plog.Printf("S%dN%d : sended sequence ids to %d\n", p.ShardID, p.NodeID, sid)
	}
	// send txs excuted in this block to the listener
	// add more message to measure more metrics
	bim := message.BlockInfoMsg{
		BlockBodyLength: len(block.Body),
		ExcutedTxs:      txExcuted,
		Broker1TxNum:    uint64(len(broker1Txs)),
		Broker1Txs:      broker1Txs,
		Broker2TxNum:    uint64(len(broker2Txs)),
		Broker2Txs:      broker2Txs,
		Epoch:           0,
		SenderShardID:   p.ShardID,
		ProposeTime:     tPropose,
		CommitTime:      time.Now(),
		CCTxNum:         uint64(len(ccTxs)),
		CCTxs:           ccTxs,
	}
	bByte, err := json.Marshal(bim)
	if err != nil {
		log.Panic()
	}
	msg_send := message.MergeMessage(message.CBlockInfo, bByte)
	go networks.TcpDial(msg_send, p.ip_nodeTable[params.DeciderShard][0])
	p.pl.Plog.Printf("S%dN%d : sended excuted txs\n", p.ShardID, p.NodeID)
	p.CurChain.Txpool.GetLocked()
	p.writeCSVline([]string{strconv.Itoa(len(p.CurChain.Txpool.TxQueue)), strconv.Itoa(len(txExcuted)), strconv.Itoa(int(bim.Relay1TxNum))})
	p.CurChain.Txpool.GetUnlocked()

	core.SendCCTxsToDstIPs(p.CurChain.Txpool.HandleTxs(block.Body))
}

func (p *PbftConsensusNode) handleBlockInRelay(block *core.Block, tPropose time.Time) {
	txExcuted := make([]*core.Transaction, 0)
	p.CurChain.Txpool.RelayPool = make(map[uint64][]*core.Transaction)
	relay1Txs := make([]*core.Transaction, 0)
	relay2Txs := make([]*core.Transaction, 0)
	innerShardTxs := make([]*core.Transaction, 0)
	ccTxs := make([]*core.Transaction, 0)
	ccLockTxs := make([]*core.Transaction, 0)
	ccMintTxs := make([]*core.Transaction, 0)

	for _, tx := range block.Body {

		if tx.IsCCTx {
			switch tx.CCTxStatus {
			case core.IsLock:
				ccLockTxs = append(ccLockTxs, tx)
			case core.IsMint:
				ccMintTxs = append(ccMintTxs, tx)
			}
			ccTxs = append(ccTxs, tx)

		} else {
			rSid := p.CurChain.Get_PartitionMap(tx.Recipient)
			sSid := p.CurChain.Get_PartitionMap(tx.Sender)

			if rSid == sSid && sSid == p.ShardID {
				innerShardTxs = append(innerShardTxs, tx)
			} else if !tx.Relayed {
				relay1Txs = append(relay1Txs, tx)
			} else {
				relay2Txs = append(relay2Txs, tx)
			}
		}
	}

	txExcuted = append(txExcuted, append(innerShardTxs, relay2Txs...)...)

	// send relay txs
	for sid := uint64(0); sid < p.pbftChainConfig.ShardNums; sid++ {
		if sid == p.ShardID {
			continue
		}
		relay := message.Relay{
			Txs:           p.CurChain.Txpool.RelayPool[sid],
			SenderShardID: p.ShardID,
			SenderSeq:     p.sequenceID,
		}
		rByte, err := json.Marshal(relay)
		if err != nil {
			log.Panic()
		}
		msg_send := message.MergeMessage(message.CRelay, rByte)
		go networks.TcpDial(msg_send, p.ip_nodeTable[sid][0])
		p.pl.Plog.Printf("S%dN%d : sended relay txs to %d\n", p.ShardID, p.NodeID, sid)
	}
	p.CurChain.Txpool.ClearRelayPool()
	// send txs excuted in this block to the listener
	// add more message to measure more metrics
	bim := message.BlockInfoMsg{
		BlockBodyLength: len(block.Body),
		ExcutedTxs:      txExcuted,
		Epoch:           0,
		Relay1Txs:       relay1Txs,
		Relay1TxNum:     uint64(len(relay1Txs)),
		SenderShardID:   p.ShardID,
		ProposeTime:     tPropose,
		CommitTime:      time.Now(),
		CCTxNum:         uint64(len(ccMintTxs)),
		CCTxs:           ccMintTxs,
	}
	bByte, err := json.Marshal(bim)
	if err != nil {
		log.Panic()
	}
	msg_send := message.MergeMessage(message.CBlockInfo, bByte)
	go networks.TcpDial(msg_send, p.ip_nodeTable[params.DeciderShard][0])
	p.pl.Plog.Printf("S%dN%d : sended excuted txs\n", p.ShardID, p.NodeID)
	p.CurChain.Txpool.GetLocked()
	p.writeCSVline([]string{strconv.Itoa(len(p.CurChain.Txpool.TxQueue)), strconv.Itoa(len(txExcuted)), strconv.Itoa(int(bim.Relay1TxNum))})
	p.CurChain.Txpool.GetUnlocked()

	core.SendCCTxsToDstIPs(p.CurChain.Txpool.HandleTxs(ccLockTxs))
}

func (p *PbftConsensusNode) ProofOfWork() {
	for {
		select {
		case <-p.pStop:
			p.pl.Plog.Printf("S%dN%d stop...\n", p.ShardID, p.NodeID)
			return
		default:
		}

		PoW.Mine()
		p.pl.Plog.Println("pow done")
		block := p.CurChain.GenerateBlock()
		blockByte, err := json.Marshal(block)
		if err != nil {
			log.Panic()
		}
		p.CurChain.AddBlock(block)
		msg := message.MergeMessage(message.POW, blockByte)
		networks.Broadcast(p.RunningNode.IPaddr, p.getNeighborNodes(), msg)

		if !params.IsRelay {
			p.handleBlockInBroker(block, time.Now())
		} else {
			p.handleBlockInRelay(block, time.Now())
		}
	}
}

var posProposeInfo = make(map[uint64]bool)

func (p *PbftConsensusNode) ProofOfStake() {
	for {
		select {
		case <-p.pStop:
			p.pl.Plog.Printf("S%dN%d stop...\n", p.ShardID, p.NodeID)
			return
		default:
		}

		time.Sleep(1 * time.Second)

		curHeight := p.CurChain.CurrentBlock.Header.Number
		if _, ok := posProposeInfo[curHeight]; ok {
			continue
		}

		if PoS.SelectProposer(curHeight) == p.NodeID {
			posProposeInfo[curHeight] = true
			p.pl.Plog.Println("pos done")
			block := p.CurChain.GenerateBlock()
			block.Header.Miner = p.NodeID
			blockByte, err := json.Marshal(block)
			if err != nil {
				log.Panic()
			}
			p.CurChain.AddBlock(block)
			msg := message.MergeMessage(message.POS, blockByte)
			networks.Broadcast(p.RunningNode.IPaddr, p.getNeighborNodes(), msg)

			if !params.IsRelay {
				p.handleBlockInBroker(block, time.Now())
			} else {
				p.handleBlockInRelay(block, time.Now())
			}
		} else {
			posProposeInfo[curHeight] = false
		}
	}
}

func (p *PbftConsensusNode) validate(content []byte) {
	var block core.Block
	err := json.Unmarshal(content, &block)
	if err != nil {
		log.Panic()
	}
	p.CurChain.AddBlock(&block)
}

// cctx proof
func (p *PbftConsensusNode) handleProof(content []byte) {
	var proof ccHandler.Proof

	err := json.Unmarshal(content, &proof)
	if err != nil {
		p.pl.Plog.Println("handle proof error", err)
	}

	time.Sleep(time.Millisecond * 1)
	var cctx *core.CCTransaction
	err = json.Unmarshal(proof.Msg, &cctx)
	if err != nil {
		p.pl.Plog.Println("handle proof err:", err)
		return
	}
	cctx.CCTxBody.Time.SetTSendDst(proof.TSend)

	p.CurChain.Txpool.AddTx2Pool(cctx.CCTxBody)
}
