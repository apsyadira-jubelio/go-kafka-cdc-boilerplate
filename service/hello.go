package service

import (
	"log"
)

type Service struct {
}

func NewService() *Service {
	return &Service{}
}

func (s *Service) Hello() {
	log.Println("hello")
}
