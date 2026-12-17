package api

import (
	"encoding/json"
	"errors"
	"log"
	"net/http"
	"strings"
)

// maxStopListBodyBytes ограничивает тело запросов стоп-листа, чтобы
// защититься от гигантских JSON-пейлоадов.
const maxStopListBodyBytes = 4096

func (h *Handler) getStopList(w http.ResponseWriter, r *http.Request) {
	words := h.storage.GetStopList().GetAll()

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"words": words,
		"count": len(words),
	}); err != nil {
		log.Printf("Ошибка кодирования JSON ответа: %v", err)
	}
}

func (h *Handler) addToStopList(w http.ResponseWriter, r *http.Request) {
	word, ok := decodeStopListWord(w, r)
	if !ok {
		return
	}

	h.storage.GetStopList().Add(word)

	w.Header().Set("Content-Type", "application/json")
	w.WriteHeader(http.StatusCreated)

	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"message": "Слово добавлено в стоп-лист",
		"word":    word,
	}); err != nil {
		log.Printf("Ошибка кодирования JSON ответа: %v", err)
	}
}

func (h *Handler) removeFromStopList(w http.ResponseWriter, r *http.Request) {
	word, ok := decodeStopListWord(w, r)
	if !ok {
		return
	}

	h.storage.GetStopList().Remove(word)

	w.Header().Set("Content-Type", "application/json")

	if err := json.NewEncoder(w).Encode(map[string]interface{}{
		"message": "Слово удалено из стоп-листа",
		"word":    word,
	}); err != nil {
		log.Printf("Ошибка кодирования JSON ответа: %v", err)
	}
}

// decodeStopListWord читает и валидирует {"word": "..."} из тела запроса
// с ограничением размера. При ошибке сам пишет JSON-ответ и возвращает false.
func decodeStopListWord(w http.ResponseWriter, r *http.Request) (string, bool) {
	r.Body = http.MaxBytesReader(w, r.Body, maxStopListBodyBytes)

	var req struct {
		Word string `json:"word"`
	}
	if err := json.NewDecoder(r.Body).Decode(&req); err != nil {
		var maxBytesErr *http.MaxBytesError
		if errors.As(err, &maxBytesErr) {
			writeJSONError(w, http.StatusRequestEntityTooLarge, "Слишком большой запрос")
		} else {
			log.Printf("Ошибка декодирования JSON запроса: %v", err)
			writeJSONError(w, http.StatusBadRequest, "Некорректный JSON")
		}
		return "", false
	}

	word := strings.TrimSpace(req.Word)
	if word == "" {
		writeJSONError(w, http.StatusBadRequest, "Слово не может быть пустым")
		return "", false
	}
	return word, true
}
