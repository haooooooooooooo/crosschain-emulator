package measure

import (
	"blockEmulator/core"
	"blockEmulator/message"
	"encoding/hex"
	"strconv"
)

type txMetricDetailTime struct {
	// normal tx time
	//TxProposeTimestamp, BlockProposeTimestamp, TxCommitTimestamp time.Time

	// relay tx time
	//Relay1CommitTimestamp, Relay2CommitTimestamp time.Time

	// broker tx time
	//Broker1CommitTimestamp, Broker2CommitTimestamp time.Time

	// cc tx time
	CCTimestamps core.TimeStamps

	// tx nonce
	Nonce uint64

	// tx type
	Type string
}

// to test Tx detail
type TestTxDetail struct {
	txHash2DetailTime map[string]*txMetricDetailTime
}

func NewTestTxDetail() *TestTxDetail {
	return &TestTxDetail{
		txHash2DetailTime: make(map[string]*txMetricDetailTime),
	}
}

func (ttd *TestTxDetail) OutputMetricName() string {
	return "Tx_Details"
}

func (ttd *TestTxDetail) UpdateMeasureRecord(b *message.BlockInfoMsg) {
	if b.BlockBodyLength == 0 { // empty block
		return
	}

	for _, tx := range b.CCTxs {
		hash := hex.EncodeToString(tx.TxHash)
		if _, ok := ttd.txHash2DetailTime[hash]; !ok {
			ttd.txHash2DetailTime[hash] = new(txMetricDetailTime)
		}
		ttd.txHash2DetailTime[hash].CCTimestamps = tx.Time
		ttd.txHash2DetailTime[hash].Nonce = tx.Nonce
		if tx.IsCCTx {
			switch tx.CCTxStatus {
			case core.IsMint:
				ttd.txHash2DetailTime[hash].Type = "mintCCTx"
			case core.IsLock:
				ttd.txHash2DetailTime[hash].Type = "lockCCTx"
			}
		} else {
			ttd.txHash2DetailTime[hash].Type = "innerTx"
		}
	}
}

func (ttd *TestTxDetail) HandleExtraMessage([]byte) {}

func (ttd *TestTxDetail) OutputRecord() (perEpochCTXs []float64, totTxNum float64) {
	ttd.writeToCSV()
	return []float64{}, 0
}

func (ttd *TestTxDetail) writeToCSV() {
	fileName := ttd.OutputMetricName()
	measureName := []string{
		"TxHash (Byte -> Big Int)",
		"type",
		"nonce",
		"ccTIS", // inject src
		"ccTL",  // lock
		"ccTLC", // lock confirm
		"ccTLS", // listen src
		"ccTSD", // send dst
		"ccTID", // inject dst
		"ccTM",  // mint
		"ccTMC", // mint confirm
		"Confirmed latency of this tx (ms)",
	}
	measureVals := make([][]string, 0)

	for key, val := range ttd.txHash2DetailTime {
		csvLine := make([]string, 0)

		csvLine = append(csvLine, key)
		csvLine = append(csvLine, val.Type)
		csvLine = append(csvLine, strconv.FormatInt(int64(val.Nonce), 10))
		csvLine = append(csvLine, TimestampsToStrings(val.CCTimestamps.GetAllTimeStamps()...)...)
		csvLine = append(csvLine, strconv.FormatInt(int64(val.CCTimestamps.TMintConfirm.Sub(val.CCTimestamps.TInjectSrc).Milliseconds()), 10))

		measureVals = append(measureVals, csvLine)
	}

	WriteMetricsToCSV(fileName, measureName, measureVals)
}
