package server

import (
	"context"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"time"

	"github.com/go-chi/chi/v5"
	chimiddleware "github.com/go-chi/chi/v5/middleware"
	"github.com/go-chi/cors"

	"streamgo/internal/api"
	"streamgo/internal/api/handlers"
	"streamgo/internal/api/middleware"
	"streamgo/internal/config"
	"streamgo/internal/database"
	"streamgo/internal/logger"
	"streamgo/internal/repository"
	"streamgo/internal/services"
	"streamgo/internal/telegram"
)

var log = logger.New("server")

// Server encapsulates the Chi router, config, and database handle.
type Server struct {
	Router      *chi.Mux
	Config      *config.Config
	DB          *database.Client
	TG          *telegram.Service
	distDir     string
	start       time.Time
	partyCancel context.CancelFunc
}

// New creates and configures a new HTTP router with middlewares and modular routes.
func New(cfg *config.Config, db *database.Client, tg *telegram.Service, filter *services.AccessFilter) *Server {
	r := chi.NewRouter()

	distDir := resolveDistDir()
	if distDir != "" {
		log.Infof("[spa] WebX frontend detected and mounted from: %s", distDir)
	}

	s := &Server{
		Router:  r,
		Config:  cfg,
		DB:      db,
		TG:      tg,
		distDir: distDir,
		start:   time.Now(),
	}

	// Global Middlewares
	r.Use(chimiddleware.RequestID)
	r.Use(chimiddleware.RealIP)
	// Toggleable HTTP request logger: completely silent when APILogs is false
	r.Use(logger.HTTPMiddleware(cfg.APILogs))
	r.Use(chimiddleware.Recoverer)

	// CORS Configuration
	corsOrigins := []string{"*"}
	if cfg.CorsOrigin != "" && cfg.CorsOrigin != "*" {
		corsOrigins = []string{cfg.CorsOrigin}
	}

	r.Use(cors.Handler(cors.Options{
		AllowedOrigins:   corsOrigins,
		AllowedMethods:   []string{"GET", "POST", "PUT", "PATCH", "DELETE", "OPTIONS", "HEAD"},
		AllowedHeaders:   []string{"Accept", "Authorization", "Content-Type", "X-CSRF-Token", "Range", "X-Secret-Key", "X-Auth-Token"},
		ExposedHeaders:   []string{"Link", "Content-Length", "Content-Range", "Accept-Ranges"},
		AllowCredentials: true,
		MaxAge:           300,
	}))

	// Intercept browser HTML navigations to serve WebX frontend SPA shell
	r.Use(s.SPAMiddleware)

	// Core System Routes
	r.Get("/", s.handleIndex)
	r.Head("/", s.handleIndex)
	r.Get("/health", s.handleHealth)

	// Listen Together / party server (wire-compatible with StreamX clients).
	// This is in-memory and does not depend on MongoDB.
	partyCtx, partyCancel := context.WithCancel(context.Background())
	s.partyCancel = partyCancel
	partySvc := services.NewPartyService(cfg)
	partyHandler := handlers.NewPartyHandler(partySvc, cfg)
	partyHandler.Routes(r)
	go partySvc.StartHeartbeat(partyCtx)
	go partySvc.StartSweeper(partyCtx)

	// Mount Domain Routes when MongoDB is available
	if db != nil {
		// Repositories
		trackRepo := repository.NewTrackRepository(db)
		artistAlbumRepo := repository.NewArtistAlbumRepository(db)
		favRepo := repository.NewFavouritePlaylistRepository(db)
		userRepo := repository.NewUserRepository(db)
		historyRepo := repository.NewHistoryRepository(db)
		dailyRepo := repository.NewDailyPlaylistRepository(db)
		accessRepo := repository.NewAccessControlRepository(db)
		recapRepo := repository.NewRecapRepository(db)

		// Services
		trackSvc := services.NewTrackService(trackRepo)
		r2Storage := services.NewR2StorageService(cfg)
		trackSvc.SetR2StorageService(r2Storage)
		alacSvc := services.NewALACService(cfg, tg, "stream_media")
		streamSvc := services.NewStreamService(trackRepo, tg)
		streamSvc.ApplyCacheConfig(cfg.TrackCacheMaxBytes, cfg.TrackCacheMaxFiles, cfg.TrackCacheMinFreeBytes)
		streamSvc.SetALACService(alacSvc)
		partySvc.SetWarmTrackFunc(func(trackID string) {
			warmCtx, warmCancel := context.WithTimeout(partyCtx, 2*time.Minute)
			defer warmCancel()
			streamSvc.WarmTrack(warmCtx, trackID)
		})
		artistAlbumSvc := services.NewArtistAlbumService(artistAlbumRepo, trackRepo)
		favPlaylistSvc := services.NewFavouritePlaylistService(favRepo, trackRepo, artistAlbumRepo)
		authSvc := services.NewAuthService(cfg, userRepo)
		authSvc.SetAccessControlRepository(accessRepo)
		discordSvc := services.NewDiscordService()
		histSvc := services.NewHistoryService(historyRepo, trackRepo)
		dailySvc := services.NewDailyPlaylistService(dailyRepo, trackRepo)
		accessSvc := services.NewAccessControlService(accessRepo)
		lyricsSvc := services.NewLyricsEnrichmentService(cfg)
		recapSvc := services.NewRecapService(recapRepo, trackRepo)

		// Handlers
		trackHandler := handlers.NewTrackHandler(trackSvc, authSvc, cfg)
		topicHandler := handlers.NewTopicHandler(trackSvc)
		streamHandler := handlers.NewStreamHandler(streamSvc, authSvc, histSvc)
		artistHandler := handlers.NewArtistHandler(artistAlbumSvc)
		albumHandler := handlers.NewAlbumHandler(artistAlbumSvc)
		favHandler := handlers.NewFavouriteHandler(favPlaylistSvc, authSvc)
		playlistHandler := handlers.NewPlaylistHandler(favPlaylistSvc, authSvc)
		authHandler := handlers.NewAuthHandler(cfg, authSvc)
		mediaExtraHandler := handlers.NewMediaExtraHandler(trackSvc, lyricsSvc, trackRepo)
		mediaExtraHandler.SetAuthService(authSvc)
		sourcesHandler := handlers.NewSourcesHandler(cfg, filter, authSvc)
		discordHandler := handlers.NewDiscordHandler(discordSvc)
		historyHandler := handlers.NewHistoryHandler(histSvc, authSvc)
		dailyHandler := handlers.NewDailyPlaylistHandler(dailySvc, authSvc)
		accessHandler := handlers.NewAccessControlHandler(accessSvc, authSvc, cfg)
		shareHandler := handlers.NewShareHandler(trackRepo, favRepo, cfg)
		recapHandler := handlers.NewRecapHandler(recapSvc, authSvc)

		// Public auth/admin/endpoint-check routes (admin endpoints enforce RequireAdminUserID/X-Secret-Key)
		trackHandler.Routes(r)
		authHandler.Routes(r)
		mediaExtraHandler.Routes(r)
		sourcesHandler.Routes(r)
		accessHandler.Routes(r)

		// Authenticated library, streaming, docs, and share routes
		r.Group(func(authR chi.Router) {
			authR.Use(middleware.RequireAuth(authSvc))
			authR.Get("/docs", s.handleDocs)
			authR.Get("/docs/*", s.handleDocs)
			authR.Head("/docs", s.handleDocs)
			authR.Get("/redoc", s.handleRedoc)
			authR.Head("/redoc", s.handleRedoc)
			authR.Get("/openapi.json", s.handleOpenAPISpec)
			authR.Head("/openapi.json", s.handleOpenAPISpec)
			topicHandler.Routes(authR)
			streamHandler.Routes(authR)
			artistHandler.Routes(authR)
			albumHandler.Routes(authR)
			favHandler.Routes(authR)
			playlistHandler.Routes(authR)
			discordHandler.Routes(authR)
			historyHandler.Routes(authR)
			dailyHandler.Routes(authR)
			shareHandler.Routes(authR)
			recapHandler.Routes(authR)
		})
	}

	// SPA & Static Asset Catch-All Handler
	r.NotFound(func(w http.ResponseWriter, r *http.Request) {
		if isAPIOrReservedPath(r.URL.Path) {
			api.RespondError(w, http.StatusNotFound, "route not found")
			return
		}

		if s.distDir != "" {
			cleanPath := filepath.Clean(strings.TrimPrefix(r.URL.Path, "/"))
			if cleanPath != "" && cleanPath != "." {
				targetPath := filepath.Join(s.distDir, cleanPath)
				if info, err := os.Stat(targetPath); err == nil && !info.IsDir() {
					if cleanPath == "sw.js" || cleanPath == "manifest.json" {
						w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
					} else if strings.HasPrefix(cleanPath, "assets/") {
						w.Header().Set("Cache-Control", "public, max-age=31536000, immutable")
					}
					http.ServeFile(w, r, targetPath)
					return
				}
			}

			// Single Page Application Navigation: Return index.html for GET/HEAD
			if r.Method == http.MethodGet || r.Method == http.MethodHead {
				indexFile := filepath.Join(s.distDir, "index.html")
				if _, err := os.Stat(indexFile); err == nil {
					w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
					w.Header().Set("Cross-Origin-Opener-Policy", "same-origin-allow-popups")
					http.ServeFile(w, r, indexFile)
					return
				}
			}
		}

		api.RespondError(w, http.StatusNotFound, "route not found")
	})

	return s
}

// Stop cancels background server loops such as the party heartbeat and sweeper.
func (s *Server) Stop() {
	if s.partyCancel != nil {
		s.partyCancel()
	}
}

func (s *Server) handleIndex(w http.ResponseWriter, r *http.Request) {
	if s.distDir != "" {
		indexFile := filepath.Join(s.distDir, "index.html")
		if _, err := os.Stat(indexFile); err == nil {
			w.Header().Set("Cache-Control", "no-cache, no-store, must-revalidate")
			w.Header().Set("Cross-Origin-Opener-Policy", "same-origin-allow-popups")
			http.ServeFile(w, r, indexFile)
			return
		}
	}
	respondJSON(w, http.StatusOK, map[string]interface{}{
		"service": "StreamGO",
		"status":  "running",
		"version": "1.0.0",
	})
}

func (s *Server) handleHealth(w http.ResponseWriter, r *http.Request) {
	dbStatus := "disabled"
	if s.DB != nil {
		ctx, cancel := context.WithTimeout(r.Context(), 2*time.Second)
		defer cancel()
		if err := s.DB.Ping(ctx); err != nil {
			dbStatus = "unhealthy: " + err.Error()
		} else {
			dbStatus = "healthy"
		}
	}

	tgStatus := "disabled"
	if s.TG != nil {
		tgStatus = s.TG.StatusString()
	}

	respondJSON(w, http.StatusOK, map[string]interface{}{
		"status":   "ok",
		"database": dbStatus,
		"telegram": tgStatus,
		"uptime":   time.Since(s.start).String(),
		"time":     time.Now().UTC().Format(time.RFC3339),
	})
}

func respondJSON(w http.ResponseWriter, status int, data interface{}) {
	w.Header().Set("Content-Type", "application/json; charset=utf-8")
	w.WriteHeader(status)
	_ = json.NewEncoder(w).Encode(data)
}
