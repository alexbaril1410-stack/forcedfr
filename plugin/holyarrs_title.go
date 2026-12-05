package main

import (
	"context"
	"encoding/json"
	"fmt"
	"strconv"
)

type holyArrsTitleMetadata struct {
	ID int64 `json:"id"`
	Kind string `json:"kind"`
	Name string `json:"name"`
	Year *int `json:"year"`
	Overview *string `json:"overview"`
	OriginalLanguage *string `json:"original_language"`
	Genres []string `json:"genres"`
	RuntimeMinutes int `json:"runtime_minutes"`
}

func (c *holyArrsClient) titleMetadata(ctx context.Context, titleID int64) (holyArrsTitleMetadata, error) {
	if titleID <= 0 {
		return holyArrsTitleMetadata{}, fmt.Errorf("invalid HolyArrs title id")
	}
	body, err := c.get(ctx, "/api/v1/titles/"+strconv.FormatInt(titleID, 10))
	if err != nil {
		return holyArrsTitleMetadata{}, fmt.Errorf("read HolyArrs title metadata: %w", err)
	}
	var title holyArrsTitleMetadata
	if err := json.Unmarshal(body, &title); err != nil {
		return holyArrsTitleMetadata{}, fmt.Errorf("decode HolyArrs title metadata: %w", err)
	}
	if title.ID != titleID || title.Name == "" {
		return holyArrsTitleMetadata{}, fmt.Errorf("HolyArrs returned incomplete or mismatched title metadata")
	}
	return title, nil
}
