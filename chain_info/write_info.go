package main

import (
	"encoding/json"
	"fmt"
	"os"
	"strconv"
)

func writeinto(chainNo int) {
	ips := make(map[uint64]map[uint64]string)

	var snm, nnm uint64
	var start_s, start_c int
	var IP string

	if chainNo == 0 {
		snm, nnm = 2, 2
		start_s, start_c = 28800, 18800
		IP = "127.0.0.1:"
	} else {
		snm, nnm = 2, 2
		start_s, start_c = 38800, 18900
		IP = "127.0.0.1:"
	}

	for i := uint64(0); i < snm; i++ {
		ips[i] = make(map[uint64]string)
		for j := uint64(0); j < nnm; j++ {
			ips[i][j] = IP + strconv.Itoa(start_s+int(i)*100+int(j))
		}
	}

	ips[uint64(0xffffffff)] = make(map[uint64]string)
	ips[uint64(0xffffffff)][0] = IP + strconv.Itoa(start_c)
	ips[uint64(0xffffffff)][1] = IP + strconv.Itoa(start_c+1)

	fmt.Println(ips)

	// open file
	file, err := os.Create(fmt.Sprint("./chain_info/chainNo", chainNo, "_IPmap.json"))
	if err != nil {
		fmt.Println("create err:", err)
		return
	}
	defer file.Close()

	// marshal to json
	json_ips, err := json.Marshal(ips)
	if err != nil {
		fmt.Println("marshal err:", err)
		return
	}

	// write
	_, err = file.Write(json_ips)
	if err != nil {
		fmt.Println("write err:", err)
		return
	}

	fmt.Println("ip map ok!")
}

func main() {
	writeinto(0)
	writeinto(1)
}
