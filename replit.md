# NEXUS LITE - Meeting Intelligence Dashboard

## Overview
A lightweight, real-time meeting intelligence application built with Flask and Flask-SocketIO. The application provides:
- Real-time participant tracking
- Speech/conversation monitoring
- Emotion detection support
- AI insights and intervention suggestions
- Live transcript recording

## Tech Stack
- **Backend**: Python 3.11, Flask, Flask-SocketIO
- **Real-time**: WebSockets via Socket.IO with eventlet
- **Frontend**: HTML/Jinja2 templates with Tailwind CSS (CDN)
- **Computer Vision**: OpenCV (headless) for optional face detection

## Project Structure
```
/
├── app.py              # Main Flask application with SocketIO events
├── templates/
│   └── index.html      # Frontend dashboard template
├── requirements.txt    # Python dependencies
└── replit.md          # This file
```

## Running the Application
The app runs on port 5000 with `python app.py`. The workflow "Start application" is configured to start automatically.

## Key Features
- **Lightweight Mode**: Optimized for low memory usage (no heavy ML models)
- **Real-time Updates**: WebSocket-based dashboard updates
- **Intervention System**: Automatic suggestions for:
  - Silence detection (participant quiet too long)
  - Dominance detection (one person speaking too much)
  - Low engagement alerts

## Development Notes
- The app uses threading mode for Socket.IO
- Background cleanup task runs every 5 minutes
- Participants timeout after 30 minutes of inactivity

## Deployment
Configured for autoscale deployment using gunicorn with eventlet worker.
