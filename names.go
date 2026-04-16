package main

import (
	"fmt"
	"math/rand"
)

var adjectives = []string{
	"Swift", "Clever", "Happy", "Brave", "Calm",
	"Bright", "Kind", "Bold", "Wise", "Gentle",
	"Eager", "Lively", "Merry", "Noble", "Proud",
	"Quick", "Sharp", "Witty", "Warm", "Cool",
	"Daring", "Fierce", "Grand", "Jolly", "Lucky",
	"Mighty", "Neat", "Perky", "Royal", "Sunny",
	"Zesty", "Agile", "Cosmic", "Dreamy", "Epic",
	"Funky", "Groovy", "Humble", "Icy", "Jazzy",
}

var animals = []string{
	"Penguin", "Fox", "Eagle", "Otter", "Panda",
	"Wolf", "Hawk", "Bear", "Deer", "Owl",
	"Dolphin", "Tiger", "Koala", "Lynx", "Raven",
	"Falcon", "Heron", "Bison", "Crane", "Viper",
	"Parrot", "Gecko", "Moose", "Finch", "Cobra",
	"Squid", "Robin", "Sloth", "Lemur", "Quail",
	"Corgi", "Orca", "Puma", "Dingo", "Ibis",
	"Wren", "Newt", "Toad", "Moth", "Mink",
}

func GenerateRandomName() string {
	adj := adjectives[rand.Intn(len(adjectives))]
	animal := animals[rand.Intn(len(animals))]
	num := rand.Intn(100)
	return fmt.Sprintf("%s %s %d", adj, animal, num)
}
