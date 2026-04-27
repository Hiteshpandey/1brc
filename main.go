package main

import (
	"bufio"
	"bytes"
	"fmt"
	"io"
	"log"
	"math"
	"os"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"sync"
	"time"
)

type Boundary struct {
	Begin int
	End   int
}

type dataSection struct {
	min   int
	max   int
	sum   int
	count int
}

type result struct {
	min float64
	avg float64
	max float64
}

func main() {
	start := time.Now()
	var workers = runtime.NumCPU()
	if len(os.Args) < 2 {
		log.Fatal("Require file path to be processed")
	}
	separator := byte('\n')
	hashSeparator := byte(';')
	startReader(65536, os.Args[1], workers, separator, hashSeparator)
	elapsed := time.Since(start)
	fmt.Println("Elapsed: ", elapsed)
}

func startReader(bufferSize int, filePath string, workers int, separtor, hashSeparator byte) {
	fmt.Println("-- STARTING CHUNKWISE FILE READER --")
	fd, err := os.Open(filePath)
	fmt.Println("-- Reading file: ", filePath)
	if err != nil {
		log.Panicln(err)
	}
	defer fd.Close()

	fileStat, _ := fd.Stat()
	fileSize := fileStat.Size()
	fmt.Println("-- File size Bytes: ", fileSize)

	chunkSize := fileSize / int64(workers)
	fmt.Println("-- File chunk size: ", chunkSize)

	fmt.Println("-- File size MBs: ", fileSize/chunkSize)

	boundaries := getBoundaries(fd, int(chunkSize), 4096, int(fileSize), separtor)
	fmt.Println("-- Boundaries created: ", boundaries)

	var wg sync.WaitGroup

	resultChan := make(chan map[string]dataSection, len(boundaries))
	for index, v := range boundaries {
		wg.Add(1)
		sectionReader := io.NewSectionReader(fd, int64(v.Begin), int64(v.End-v.Begin)) // the SectionFileReader reads from beginBoundary but the next parameter is how many bytes to read. to calculate that we can simply calculate the difference between starting byte and ending byte to find number of bytes to read.
		go SectionFileReader(bufferSize, sectionReader, separtor, hashSeparator, resultChan, &wg, index)
	}

	wg.Wait()

	close(resultChan)

	finalOutput(resultChan)

}

func SectionFileReader(bufferSize int, sr io.Reader, separator, hashSeparator byte, resultChan chan<- map[string]dataSection, wg *sync.WaitGroup, index int) {
	// output hash
	result := make(map[string]dataSection, 1000)

	buf := make([]byte, bufferSize)
	start := 0 //tracking the start point of buffer. In cases where we want to preserve data after \n for next iteration

	reader := bufio.NewReader(sr) // pass section reader to buffered reader

	for {
		linesRead, err := reader.Read(buf[start:cap(buf)]) // read from data and into the buffer after start position, if there's some residue data, read to index after the preserved data from past iteration
		// cap(buf) will ensure that the buffer reader sees all memory location while assigning bytes, since it is dependent on the length of the byte
		if linesRead == 0 {
			if err == io.EOF {
				// Check if after all operations, there's still pending value in the buffer, print it.
				if start > 0 {
					//fmt.Println("EOF: ", string(buf[:start]))
					tmpLine := buf[:start] // this time start is the last byte we want to read becuase it was till last we copied, we don't want data after
					hindex := bytes.IndexByte(tmpLine, hashSeparator)
					// extract number
					numb := tmpLine[hindex+1:]

					// Optimization: need to build string by reading bytes but skipping ".", then multiply by -1 if string starts with "-". Need to process only integer for that
					numb = bytes.ReplaceAll(numb, []byte("."), []byte(""))
					value, _ := strconv.Atoi(string(numb))

					mapdata, ok := result[string(tmpLine[:hindex])]
					if !ok {
						result[string(tmpLine[:hindex])] = dataSection{min: value, max: value, sum: value, count: 1}
					} else {
						mapdata.min = min(mapdata.min, value)
						mapdata.max = max(mapdata.max, value)
						mapdata.sum = mapdata.sum + value
						mapdata.count += 1
						result[string(tmpLine[:hindex])] = mapdata
					}
				}
				break
			}
			if err != nil {
				log.Panicln(err)
				break
			}
		}
		tmpLine := buf[:start+linesRead] // only setting array length to values till the lenght of values read. else the data after the length that might be data garbage will be seen to us like padded 0s where data is not there, we just fetch data we are getting.
		// in case of already some values left from previous iteration, the start will be index of pending data , after which new values will be added, overriding the values we don't need, used in the previous iteration

		// only want data till \n for this row
		for {
			byteIndex := bytes.IndexByte(tmpLine, separator)
			if byteIndex == -1 {
				copy(buf, tmpLine) // very critical for copying leftover data to our buffer, this appends our data to head of the buffer without reducing the buffer size
				// now the buf still has the original data read from read filling all it slices size of the read word, but we move the left over data to the front
				// this will make the data we want in the front with size being the tail index of that data, and rest of the data in slice is the original data getting overlapped with the traildata in the front, that is now garbage for us, since we aready used it to print.
				// in the next iteration the data will read from start index onwards, avoiding overriding the trail data we want
				start = len(tmpLine) // no \n found, we are preserving this data in buffer, next loop we will read and append data after this start value
				break                // go back to main for loop
			}

			// Process Line
			//key := tmpLine[:hindex]
			//val := tmpLine[hindex+1 : byteIndex]
			hindex := bytes.IndexByte(tmpLine[:byteIndex], hashSeparator)
			// extract number
			numb := tmpLine[hindex+1 : byteIndex]
			//if bytes.Contains(tmpLine[:hindex], []byte("Abha")) && index == 9 {
			//	fmt.Println("TMPLINE: ", string(tmpLine))
			//	fmt.Println("Index:", index, " | ", string(tmpLine[:hindex]), string(numb), " | ", string(tmpLine[:byteIndex]))
			//}
			numb = bytes.ReplaceAll(numb, []byte("."), []byte(""))
			value, _ := strconv.Atoi(string(numb))

			mapdata, ok := result[string(tmpLine[:hindex])]
			if !ok {
				result[string(tmpLine[:hindex])] = dataSection{min: value, max: value, sum: value, count: 1}
			} else {
				mapdata.min = min(mapdata.min, value)
				mapdata.max = max(mapdata.max, value)
				mapdata.sum = mapdata.sum + value
				mapdata.count += 1
				result[string(tmpLine[:hindex])] = mapdata
			}

			tmpLine = tmpLine[byteIndex+1:] // Break the values, put data after the printed values in the tempbuffer
		}
	}
	resultChan <- result
	wg.Done()
}

func getBoundaries(fd *os.File, chunksize, bufferSize, fileSize int, separator byte) []Boundary {
	tbuf := make([]byte, bufferSize)
	boundaries := []Boundary{}
	var start = 0
	var end = 0
	for end < fileSize {
		// Calculate initial chunk
		end = start + chunksize
		sreader := io.NewSectionReader(fd, int64(end), int64(end+bufferSize))
		read, err := sreader.ReadAt(tbuf, 0)
		if read == 0 {
			if err == io.EOF {
				boundaries = append(boundaries, Boundary{Begin: start, End: fileSize})
				break
			}
			if err != nil {
				log.Panicln(err)
			}
		}
		pos := bytes.IndexByte(tbuf, separator)
		if pos == -1 {
			// WARNING: need to handle if \n not found in current bytes or till till eof
			boundaries = append(boundaries, Boundary{Begin: start, End: fileSize})
			break
		}

		boundaries = append(boundaries, Boundary{Begin: start, End: end + pos})
		start = end + pos + 1
	}

	return boundaries
}

func finalOutput(ch chan map[string]dataSection) {
	mergeMap := make(map[string]dataSection, 1000)
	var d result

	output := make(map[string]result, 1000)
	sortedKeys := []string{}

	for v := range ch {
		for key, val := range v {
			if dsd, ok := mergeMap[key]; ok {
				dsd.count = dsd.count + val.count
				dsd.sum = dsd.sum + val.sum

				dsd.max = max(val.max, dsd.max)
				dsd.min = min(val.min, dsd.min)
				mergeMap[key] = dsd
				continue
			}
			mergeMap[key] = val
		}
	}

	for key, val := range mergeMap {
		d.max = float64(val.max) / 10
		d.min = float64(val.min) / 10
		d.avg = math.Round(float64(val.sum)/float64(val.count)) / 10 // specific for this challenge it requires ceil rounding if .5
		output[key] = d
		sortedKeys = append(sortedKeys, key)
	}

	slices.Sort(sortedKeys)

	outputString := "{"
	for _, v := range sortedKeys {
		outputString += fmt.Sprintf("%s=%.1f/%.1f/%.1f, ", v, output[v].min, output[v].avg, output[v].max)
	}
	outputString = strings.TrimRight(outputString, ", \"")
	outputString += "}"

	fmt.Println(outputString)
}

//func roundToHalf(val float64) float64 {
//	// Multiply by 2, round to nearest integer, divide by 2
//	return math.Round(val*2) / 2
//}
