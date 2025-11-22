package main

import (
	"context"
	"crypto/sha1"
	"encoding/hex"
	"encoding/json"
	"fmt"
	"log"
	"os"

	"github.com/gofiber/fiber/v2"
	"github.com/redis/go-redis/v9"
)

type loginRequest struct {
	Username string `json:"username"`
	Password string `json:"password"`
}

type redisLoginRecord struct {
	RealName       string `json:"realname"`
	Email          string `json:"email"`
	Password       string `json:"password"`
	LegacyPassword string `json:"passoword"`
}

func (r redisLoginRecord) hashedPassword() string {
	if r.Password != "" {
		return r.Password
	}
	return r.LegacyPassword
}

func main() {
	redisAddr := getenv("REDIS_ADDR", "localhost:6379")
	rdb := redis.NewClient(&redis.Options{Addr: redisAddr})
	ctx := context.Background()

	if err := rdb.Ping(ctx).Err(); err != nil {
		log.Fatalf("unable to connect to redis at %s: %v", redisAddr, err)
	}

	app := fiber.New()

	app.Post("/login", func(c *fiber.Ctx) error {
		var payload loginRequest
		if err := c.BodyParser(&payload); err != nil {
			return fiber.NewError(fiber.StatusBadRequest, "invalid request body")
		}
		if payload.Username == "" || payload.Password == "" {
			return fiber.NewError(fiber.StatusBadRequest, "username and password are required")
		}

		key := fmt.Sprintf("login_%s", payload.Username)
		data, err := rdb.Get(ctx, key).Result()
		if err == redis.Nil {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid credentials")
		}
		if err != nil {
			log.Printf("redis get failed: %v", err)
			return fiber.NewError(fiber.StatusInternalServerError, "failed to read user data")
		}

		var record redisLoginRecord
		if err := json.Unmarshal([]byte(data), &record); err != nil {
			log.Printf("redis json parse failed: %v", err)
			return fiber.NewError(fiber.StatusInternalServerError, "stored user data invalid")
		}

		if record.hashedPassword() == "" {
			return fiber.NewError(fiber.StatusUnauthorized, "user has no password set")
		}

		if hashSHA1(payload.Password) != record.hashedPassword() {
			return fiber.NewError(fiber.StatusUnauthorized, "invalid credentials")
		}

		return c.JSON(fiber.Map{
			"message":  "login success",
			"realname": record.RealName,
			"email":    record.Email,
		})
	})

	log.Fatal(app.Listen(getenv("FIBER_ADDR", ":8081")))
}

func hashSHA1(value string) string {
	sum := sha1.Sum([]byte(value))
	return hex.EncodeToString(sum[:])
}

func getenv(key, fallback string) string {
	if v := os.Getenv(key); v != "" {
		return v
	}
	return fallback
}