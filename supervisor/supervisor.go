// Supervisor is an abstract role in this simulator that may read txs, generate partition infos,
// and handle history data.

package supervisor

import (
	"blockEmulator/ccHandler"
	"blockEmulator/core"
	"blockEmulator/message"
	"blockEmulator/networks"
	"blockEmulator/params"
	"blockEmulator/supervisor/committee"
	"blockEmulator/supervisor/measure"
	"blockEmulator/supervisor/signal"
	"blockEmulator/supervisor/supervisor_log"
	"bufio"
	"encoding/json"
	"io"
	"log"
	"net"
	"strings"
	"sync"
	"sync/atomic"
	"time"
)

type Supervisor struct {
	// basic infos
	IPaddr       string // ip address of this Supervisor
	ChainConfig  *params.ChainConfig
	Ip_nodeTable map[uint64]map[uint64]string

	// tcp controll
	listenStop bool
	tcpLn      net.Listener
	tcpLock    sync.Mutex
	// logger module
	sl *supervisor_log.SupervisorLog

	// control components
	Ss *signal.StopSignal // to control the stop message sending

	// supervisor and committee components
	comMod committee.CommitteeModule

	// measure components
	testMeasureMods []measure.MeasureModule

	// diy, add more structures or classes here ...

	// cc tcp listener
	CCTcpLn map[string]net.Listener
}

func (d *Supervisor) NewSupervisor(ip string, pcc *params.ChainConfig, committeeMethod string, supervisorID uint64, mearsureModNames ...string) {
	d.IPaddr = ip
	d.ChainConfig = pcc

	d.Ip_nodeTable = params.IPmap_nodeTable[params.ChainNo]
	d.sl = supervisor_log.NewSupervisorLog()
	d.Ss = signal.NewStopSignal(20)

	// cc
	d.CCTcpLn = make(map[string]net.Listener)

	switch committeeMethod {
	case "CLPA_Broker":
		d.comMod = committee.NewCLPACommitteeMod_Broker(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize, 80)
	case "CLPA":
		d.comMod = committee.NewCLPACommitteeModule(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize, 80)
	case "Broker":
		d.comMod = committee.NewBrokerCommitteeMod(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize)
	default:
		d.comMod = committee.NewRelayCommitteeModule(d.Ip_nodeTable, d.Ss, d.sl, params.FileInput, params.TotalDataSize, params.BatchSize, supervisorID)
	}

	d.testMeasureMods = make([]measure.MeasureModule, 0)
	for _, mModName := range mearsureModNames {
		switch mModName {
		case "Tx_Details":
			d.testMeasureMods = append(d.testMeasureMods, measure.NewTestTxDetail())
		default:
		}
	}
}

// Supervisor received the block informatino from the leaders, and handle these
// message to measure the performances.
func (d *Supervisor) handleBlockInfos(content []byte) {
	bim := new(message.BlockInfoMsg)

	err := json.Unmarshal(content, bim)
	if err != nil {
		log.Panic()
	}
	// StopSignal check
	if bim.BlockBodyLength == 0 {
		d.Ss.StopGap_Inc()
	} else {
		d.Ss.StopGap_Reset()
	}

	d.comMod.HandleBlockInfo(bim)

	// measure update
	for _, measureMod := range d.testMeasureMods {
		measureMod.UpdateMeasureRecord(bim)
	}
	// add codes here ...
}

// read transactions from dataFile. When the number of data is enough,
// the Supervisor will do re-partition and send partitionMSG and txs to leaders.
func (d *Supervisor) SupervisorTxHandling() {
	if params.ChainNo == 0 {
		d.comMod.MsgSendingControl()
	}
	go d.comMod.TxSending(&d.listenStop)
	time.Sleep(50 * time.Second)

	// TxHandling is end
	for !d.Ss.GapEnough() { // wait all txs to be handled
		time.Sleep(time.Second)
	}
	// for end, now stop
	time.Sleep(time.Second * 20)
	// send stop message
	stopmsg := message.MergeMessage(message.CStop, []byte("this is a stop message~"))
	d.sl.Slog.Println("Supervisor: now sending cstop message to all nodes")
	for sid := uint64(0); sid < d.ChainConfig.ShardNums; sid++ {
		for nid := uint64(0); nid < d.ChainConfig.Nodes_perShard; nid++ {
			networks.TcpDial(stopmsg, d.Ip_nodeTable[sid][nid])
		}
	}
	d.sl.Slog.Println("Supervisor: now Closing")
	d.listenStop = true
	d.CloseSupervisor()
}

var ccLsnMapLock sync.Mutex

func (d *Supervisor) CCTcpListen() {
	t0 := time.Now().UnixMicro()
	var cctxCount atomic.Uint64

	d.sl.Slog.Println("CCTcpListen: cc listen:", params.IPmap_nodeTable[params.ChainNo][params.DeciderShard][1])
	go d.ccTcpListen(params.IPmap_nodeTable[params.ChainNo][params.DeciderShard][1], &cctxCount)

	go func() {
		for {
			time.Sleep(3 * time.Second)
			d.sl.Slog.Println("total tx num:", cctxCount.Load())
			d.sl.Slog.Println("now tps:", float64(cctxCount.Load())/(float64(time.Now().UnixMicro()-t0)*1e-6))
		}
	}()
}

func (d *Supervisor) ccTcpListen(ip string, cctxCount *atomic.Uint64) {
	d.sl.Slog.Println("ccTcpListen: start to listen cctx at:", ip)
	ln, err := net.Listen("tcp", strings.Join([]string{"0.0.0.0", strings.Split(ip, ":")[1]}, ":"))
	d.sl.Slog.Println("ccTcpListen: over listen at:", ip)
	if err != nil {
		d.sl.Slog.Println("ccTcpListen: fail listen at:", ip)
		log.Panic(err)
	}
	ccLsnMapLock.Lock()
	d.sl.Slog.Println("ccTcpListen: success listen at:", ip)
	d.CCTcpLn[ip] = ln
	ccLsnMapLock.Unlock()

	sid := 0
	for {
		conn, err := d.CCTcpLn[ip].Accept()
		if err != nil {
			d.sl.Slog.Println("cc listen err:", err)
			return
		} else {
			d.sl.Slog.Println("listen from", conn.RemoteAddr())
		}
		go d.handleCCTransaction(conn, ip, cctxCount)
		sid++
	}
}

var ccHandleLock = sync.Mutex{}

func (d *Supervisor) handleCCTransaction(conn net.Conn, ccIP string, cnt *atomic.Uint64) {
	// get transaction from conn and transform to tx struct
	defer conn.Close()
	cctxReader := bufio.NewReader(conn)

	ccTxPool := core.NewCCTxPool()

	go d.handleCCTxsInCCTxPool(ccTxPool)

	for {
		msg, err := cctxReader.ReadBytes('\n')
		d.sl.Slog.Println("handleCCTransaction: start to read cctx at:", ccIP, len(msg))
		if err != nil {
			//d.sl.Slog.Println("handleCCTransaction: err conn at:", ccIP)
			log.Panic(err)
		}
		tListen := time.Now()

		var cctxs []*core.CCTransaction
		err = json.Unmarshal(msg, &cctxs)
		if err != nil {
			d.sl.Slog.Println("handleCCTransaction: err unmarshal at:", ccIP)
			log.Panic(err)
			return
		}

		ccTxPool.PushCCTxs(tListen, cctxs)
		cnt.Add(uint64(len(cctxs)))

		d.sl.Slog.Println("handleCCTransaction: success unmarshal at:", ccIP, "number of cctxs:", uint64(len(cctxs)))
	}
}

func (d *Supervisor) handleCCTxsInCCTxPool(ccTxPool *core.CCTxPool) {
	for {
		tListen, cctxs, err := ccTxPool.PopCCTxs()
		if err != nil {
			//d.sl.Slog.Println(err)
			continue
		}

		ccHandleLock.Lock()
		for _, cctx := range cctxs {
			cctx.CCTxBody.Time.SetTListenSrc(tListen)

			if cctx.CCTxBody.IsCCTx {
				cctxBytes, err := json.Marshal(cctx)
				if err != nil {
					d.sl.Slog.Panic(err)
				}

				time.Sleep(time.Millisecond * 1)

				proof := &ccHandler.Proof{
					TxHash: cctx.CCTxBody.TxHash,
					Msg:    cctxBytes,
					TSend:  time.Now(),
				}
				proofBytes, err := json.Marshal(proof)
				if err != nil {
					d.sl.Slog.Panic(err)
				}

				msgProof := message.MergeMessage(message.CCProof, proofBytes)
				go networks.TcpDial(msgProof, d.Ip_nodeTable[uint64(cctx.DstSid)][0])
			}
		}
		ccHandleLock.Unlock()
	}
}

// handle message. only one message to be handled now
func (d *Supervisor) handleMessage(msg []byte) {
	msgType, content := message.SplitMessage(msg)
	switch msgType {
	case message.CBlockInfo:
		d.handleBlockInfos(content)
		// add codes for more functionality
	default:
		d.comMod.HandleOtherMessage(msg)
		for _, mm := range d.testMeasureMods {
			mm.HandleExtraMessage(msg)
		}
	}
}

func (d *Supervisor) handleClientRequest(con net.Conn) {
	defer con.Close()
	clientReader := bufio.NewReader(con)
	for {
		clientRequest, err := clientReader.ReadBytes('\n')
		switch err {
		case nil:
			d.tcpLock.Lock()
			d.handleMessage(clientRequest)
			d.tcpLock.Unlock()
		case io.EOF:
			log.Println("client closed the connection by terminating the process")
			return
		default:
			log.Printf("error: %v\n", err)
			return
		}
	}
}

func (d *Supervisor) TcpListen() {
	ln, err := net.Listen("tcp", d.IPaddr)
	if err != nil {
		log.Panic(err)
	}
	d.tcpLn = ln
	for {
		conn, err := d.tcpLn.Accept()
		if err != nil {
			return
		}
		go d.handleClientRequest(conn)
	}
}

// tcp listen for Supervisor
func (d *Supervisor) OldTcpListen() {
	ipaddr, err := net.ResolveTCPAddr("tcp", d.IPaddr)
	if err != nil {
		log.Panic(err)
	}
	ln, err := net.ListenTCP("tcp", ipaddr)
	d.tcpLn = ln
	if err != nil {
		log.Panic(err)
	}
	d.sl.Slog.Printf("Supervisor begins listening：%s\n", d.IPaddr)

	for {
		conn, err := d.tcpLn.Accept()
		if err != nil {
			if d.listenStop {
				return
			}
			log.Panic(err)
		}
		b, err := io.ReadAll(conn)
		if err != nil {
			log.Panic(err)
		}
		d.handleMessage(b)
		conn.(*net.TCPConn).SetLinger(0)
		defer conn.Close()
	}
}

// close Supervisor, and record the data in .csv file
func (d *Supervisor) CloseSupervisor() {
	d.sl.Slog.Println("Closing...")
	for _, measureMod := range d.testMeasureMods {
		d.sl.Slog.Println(measureMod.OutputMetricName())
		d.sl.Slog.Println(measureMod.OutputRecord())
		println()
	}
	networks.CloseAllConnInPool()
	d.tcpLn.Close()
}
