package config

import (
	"fmt"
	"os"
	"time"

	"github.com/ilyakaznacheev/cleanenv"
	"github.com/joho/godotenv"
)

type Config struct {
	Env           string        `yaml:"env"`
	RPCUrl        string        `yaml:"rpc_url" env-required:"true"`
	ClientTimeout time.Duration `yaml:"client_timeout" env-default:"5s"`
	PathContracts PathContracts `yaml:"path_contracts"`
	Clients       ClientsConfig `yaml:"clients"`
	Outbox        OutboxConfig  `yaml:"outbox"`
	Database      `yaml:"database"`
	ListContracts
}

type ListContracts struct {
	SubscriptionContract string `env-required:"true" env:"SUBSCRIPTION_CONTRACT"`
	MarketplaceContract  string `env-required:"true" env:"MARKETPLACE_CONTRACT"`
	GiftContract         string `env-required:"true" env:"GIFT_CONTRACT"`
	PlanContract         string `env-required:"true" env:"PLAN_CONTRACT"`
	DonateContract       string `env-required:"true" env:"DONATE_CONTRACT"`
}

type PathContracts struct {
	SubscriptionPath string `yaml:"subscription_abi_path" env-required:"true"`
	MarketplacePath  string `yaml:"marketplace_abi_path" env-required:"true"`
	GiftPath         string `yaml:"gift_abi_path" env-required:"true"`
	PlanPath         string `yaml:"plan_abi_path" env-required:"true"`
	DonatePath       string `yaml:"donate_abi_path" env-required:"true"`
}

type Database struct {
	Host     string `yaml:"host" env-required:"true" env:"POSTGRES_HOST"`
	Port     int    `yaml:"port" env-required:"true" env:"POSTGRES_PORT"`
	User     string `yaml:"user" env-required:"true" env:"POSTGRES_USER"`
	Password string `yaml:"password" env-required:"true" env:"POSTGRES_PASSWORD"`
	Name     string `yaml:"name" env-required:"true" env:"POSTGRES_DB"`
	SSLMode  string `yaml:"sslmode" env-default:"disable" env:"POSTGRES_SSLMODE"`
}

type OutboxConfig struct {
	BatchSize    int           `yaml:"batch_size" env-default:"100"`
	MaxRetries   int           `yaml:"max_retries" env-default:"5"`
	PollInterval time.Duration `yaml:"poll_interval" env-default:"1s"`
	BaseDelay    time.Duration `yaml:"base_delay" env-default:"100ms"`
	MaxDelay     time.Duration `yaml:"max_delay" env-default:"5s"`
}

type ClientKafka struct {
	Brokers []string `yaml:"brokers" env-required:"true"`
	Topic   string   `yaml:"topic" env-required:"true"`
}

type ClientsConfig struct {
	Kafka ClientKafka `yaml:"kafka"`
}

func MustLoad() *Config {
	if err := godotenv.Load(); err != nil {
		panic("Error loading .env file")
	}

	configPath := os.Getenv("CONFIG_PATH")
	if configPath == "" {
		panic(fmt.Sprintf("Config path %s not found", configPath))
	}

	if _, err := os.Stat(configPath); os.IsNotExist(err) {
		panic("config file does not exist: " + configPath)
	}

	var cfg Config

	if err := cleanenv.ReadConfig(configPath, &cfg); err != nil {
		panic("failed to read config: " + err.Error())
	}

	return &cfg
}
