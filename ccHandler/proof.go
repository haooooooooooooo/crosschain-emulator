package ccHandler

import "time"

type Proof struct {
	TxHash []byte
	Msg    []byte
	TSend  time.Time
}
