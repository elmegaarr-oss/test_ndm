package main

import (
	"fmt"
	"net/http"
	"os"
	"strconv"
	"sync"
	"time"
)

type Queue struct {
	mu       sync.Mutex
	messages []string
	waiters  []*waiter
}

type waiter struct {
	ch chan string
}

func NewQueue() *Queue {
	return &Queue{}
}

func (q *Queue) Enqueue(msg string) {
	q.mu.Lock()
	defer q.mu.Unlock()
	if len(q.waiters) > 0 {
		w := q.waiters[0]
		q.waiters = q.waiters[1:]
		w.ch <- msg
		return
	}
	q.messages = append(q.messages, msg)
}

func (q *Queue) Dequeue(timeout time.Duration) (string, bool) {
	q.mu.Lock()
	if len(q.messages) > 0 {
		msg := q.messages[0]
		q.messages = q.messages[1:]
		q.mu.Unlock()
		return msg, true
	}
	if timeout == 0 {
		q.mu.Unlock()
		return "", false
	}
	w := &waiter{ch: make(chan string, 1)}
	q.waiters = append(q.waiters, w)
	q.mu.Unlock()

	select {
	case msg := <-w.ch:
		return msg, true
	case <-time.After(timeout):
		q.mu.Lock()
		for i, waiter := range q.waiters {
			if waiter == w {
				q.waiters = append(q.waiters[:i], q.waiters[i+1:]...)
				break
			}
		}
		q.mu.Unlock()
		select {
		case msg := <-w.ch:
			return msg, true
		default:
			return "", false
		}
	}
}

var queues = struct {
	sync.Mutex
	m map[string]*Queue
}{m: make(map[string]*Queue)}

func getQueue(name string) *Queue {
	queues.Lock()
	defer queues.Unlock()
	q, ok := queues.m[name]
	if !ok {
		q = NewQueue()
		queues.m[name] = q
	}
	return q
}

func main() {
	if len(os.Args) != 2 {
		fmt.Fprintf(os.Stderr, "Usage: %s <port>\n", os.Args[0])
		os.Exit(1)
	}
	port := os.Args[1]

	http.HandleFunc("/", func(w http.ResponseWriter, r *http.Request) {
		queueName := r.URL.Path[1:]
		if queueName == "" {
			w.WriteHeader(http.StatusBadRequest)
			return
		}
		switch r.Method {
		case http.MethodPut:
			v := r.URL.Query().Get("v")
			if v == "" {
				w.WriteHeader(http.StatusBadRequest)
				return
			}
			getQueue(queueName).Enqueue(v)
			w.WriteHeader(http.StatusOK)
		case http.MethodGet:
			timeoutStr := r.URL.Query().Get("timeout")
			var timeout time.Duration
			if timeoutStr != "" {
				t, err := strconv.Atoi(timeoutStr)
				if err != nil || t < 0 {
					w.WriteHeader(http.StatusBadRequest)
					return
				}
				timeout = time.Duration(t) * time.Second
			}
			msg, ok := getQueue(queueName).Dequeue(timeout)
			if !ok {
				w.WriteHeader(http.StatusNotFound)
				return
			}
			w.WriteHeader(http.StatusOK)
			w.Write([]byte(msg))
		default:
			w.WriteHeader(http.StatusMethodNotAllowed)
		}
	})
	http.ListenAndServe(":"+port, nil)
}
