package core

import (
	"errors"
	"fmt"
	"sync"
	"time"
)

var (
	errEmptyCCTxPool   = errors.New("empty tx pool")
	errPopFromCCTxPool = errors.New("pop from tx pool err")
)

type CCTxPool struct {
	ccTxsQueue []ccTxs
	ccTxsLock  sync.Mutex
}

type ccTxs struct {
	listenTime time.Time
	ccTxs      []*CCTransaction
}

func NewCCTxPool() *CCTxPool {
	return &CCTxPool{
		ccTxsQueue: make([]ccTxs, 0),
		ccTxsLock:  sync.Mutex{},
	}
}

func (cp *CCTxPool) IsEmpty() error {
	if cp.ccTxsQueue == nil || len(cp.ccTxsQueue) == 0 {
		return errEmptyCCTxPool
	}
	return nil
}

func (cp *CCTxPool) PushCCTxs(t time.Time, cctxs []*CCTransaction) {
	cp.ccTxsLock.Lock()
	defer cp.ccTxsLock.Unlock()

	time2cctxs := ccTxs{
		listenTime: t,
		ccTxs:      cctxs,
	}
	cp.ccTxsQueue = append(cp.ccTxsQueue, time2cctxs)
}

func (cp *CCTxPool) PopCCTxs() (time.Time, []*CCTransaction, error) {
	cp.ccTxsLock.Lock()
	defer cp.ccTxsLock.Unlock()

	if err := cp.IsEmpty(); err != nil {
		return time.Time{}, nil, fmt.Errorf("%w: %w", errPopFromCCTxPool, err)
	}

	res := cp.ccTxsQueue[0]
	cp.ccTxsQueue = cp.ccTxsQueue[1:]

	return res.listenTime, res.ccTxs, nil
}
