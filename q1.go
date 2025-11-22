package main

import (
    "fmt"
    "time"
)

func worker(ch chan int) {
    for val := range ch {
        fmt.Println("Received:", val)
    }
}

func main() {
    ch := make(chan int)
    go worker(ch)

    for i := 0; i < 3; i++ {
        ch <- i
    }

    close(ch)
    time.Sleep(time.Second)
}

