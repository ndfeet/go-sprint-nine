package main

import (
	"context"
	"fmt"
	"log"
	"sync"
	"sync/atomic"
	"time"
)

// Generator генерирует последовательность чисел 1,2,3,... и
// отправляет их в канал ch. Для каждого числа вызывается fn.
func Generator(ctx context.Context, ch chan<- int64, fn func(int64)) {
	n := int64(1)
	for {
		select {
		case <-ctx.Done():
			close(ch) // закрываем канал при завершении генератора
			return
		case ch <- n:
			fn(n) // безопасно считаем сумму и количество
			n++
		}
	}
}

// Worker читает числа из канала in и отправляет их в канал out
func Worker(in <-chan int64, out chan<- int64) {
	for v := range in {
		out <- v
		time.Sleep(time.Millisecond) // пауза
	}
	close(out)
}

func main() {
	chIn := make(chan int64)

	// Создание контекста с таймаутом
	ctx, cancel := context.WithTimeout(context.Background(), time.Second*2)
	defer cancel()

	// потокобезопасные счетчики
	var inputSum int64
	var inputCount int64

	// Запуск генератора
	go Generator(ctx, chIn, func(n int64) {
		atomic.AddInt64(&inputSum, n)
		atomic.AddInt64(&inputCount, 1)
	})

	const NumOut = 5
	outs := make([]chan int64, NumOut)
	for i := 0; i < NumOut; i++ {
		outs[i] = make(chan int64)
		go Worker(chIn, outs[i])
	}

	amounts := make([]int64, NumOut)
	chOut := make(chan int64, NumOut)
	var wg sync.WaitGroup

	// Сбор чисел из каналов outs
	for i := 0; i < NumOut; i++ {
		wg.Add(1)
		go func(i int) {
			defer wg.Done()
			for v := range outs[i] {
				amounts[i]++
				chOut <- v
			}
		}(i)
	}

	go func() {
		wg.Wait()
		close(chOut)
	}()

	var count int64
	var sum int64

	// Чтение результатов из chOut
	for v := range chOut {
		sum += v
		count++
	}

	// Вывод результатов
	fmt.Println("Количество чисел", inputCount, count)
	fmt.Println("Сумма чисел", inputSum, sum)
	fmt.Println("Разбивка по каналам", amounts)

	// Проверка результатов
	if inputSum != sum {
		log.Fatalf("Ошибка: суммы чисел не равны: %d != %d\n", inputSum, sum)
	}
	if inputCount != count {
		log.Fatalf("Ошибка: количество чисел не равно: %d != %d\n", inputCount, count)
	}
	for _, v := range amounts {
		inputCount -= v
	}
	if inputCount != 0 {
		log.Fatalf("Ошибка: разделение чисел по каналам неверное\n")
	}
}
