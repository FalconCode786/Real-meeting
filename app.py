# app.py
import os
import json
import base64
import asyncio
import sqlite3
import numpy as np
from datetime import datetime, timedelta
from flask import Flask, render_template, request, jsonify, session
from flask_socketio import SocketIO, emit, join_room, leave_room
from threading import Lock
import threading
import time
from collections import defaultdict, deque
import hashlib

app = Flask(__name__)
app.config['SECRET_KEY'] = os.environ.get('SECRET_KEY', 'meeting-intelligence-secret')
socketio = SocketIO(app, cors_allowed_origins="*", async_mode='threading')

# Database setup
DATABASE = '/tmp/meetings.db' if os.environ.get('VERCEL_ENV') else 'meetings.db'

def init_db():
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    
    # Meetings table
    c.execute('''CREATE TABLE IF NOT EXISTS meetings (
        id TEXT PRIMARY KEY,
        name TEXT,
        admin_id TEXT,
        created_at TIMESTAMP,
        status TEXT,
        effectiveness_score REAL,
        insights TEXT
    )''')
    
    # Participants table
    c.execute('''CREATE TABLE IF NOT EXISTS participants (
        id TEXT PRIMARY KEY,
        meeting_id TEXT,
        name TEXT,
        role TEXT,
        joined_at TIMESTAMP,
        left_at TIMESTAMP,
        speaking_time INTEGER DEFAULT 0,
        video_frames TEXT,
        FOREIGN KEY (meeting_id) REFERENCES meetings(id)
    )''')
    
    # Interventions table
    c.execute('''CREATE TABLE IF NOT EXISTS interventions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        meeting_id TEXT,
        type TEXT,
        message TEXT,
        triggered_at TIMESTAMP,
        acknowledged BOOLEAN DEFAULT 0,
        FOREIGN KEY (meeting_id) REFERENCES meetings(id)
    )''')
    
    # Transcriptions table
    c.execute('''CREATE TABLE IF NOT EXISTS transcriptions (
        id INTEGER PRIMARY KEY AUTOINCREMENT,
        meeting_id TEXT,
        participant_id TEXT,
        text TEXT,
        sentiment REAL,
        timestamp TIMESTAMP,
        FOREIGN KEY (meeting_id) REFERENCES meetings(id)
    )''')
    
    conn.commit()
    conn.close()

init_db()

# In-memory state for real-time processing
meetings = {}
participants = {}
analysis_threads = {}

# Meeting Analysis Engine
class MeetingAnalyzer:
    def __init__(self, meeting_id):
        self.meeting_id = meeting_id
        self.participants_data = {}
        self.transcript_buffer = deque(maxlen=100)
        self.video_buffer = deque(maxlen=50)
        self.audio_features = deque(maxlen=100)
        self.start_time = time.time()
        self.lock = Lock()
        self.intervention_history = []
        self.effectiveness_metrics = {
            'participation_balance': 1.0,
            'sentiment_trend': 0.0,
            'engagement_score': 0.5,
            'topic_coherence': 1.0,
            'meeting_pace': 0.5
        }
        
    def add_participant(self, participant_id, name):
        with self.lock:
            self.participants_data[participant_id] = {
                'name': name,
                'speaking_history': deque(maxlen=50),
                'last_spoke': time.time(),
                'total_words': 0,
                'interruptions': 0,
                'attention_score': 1.0,
                'emotion_history': deque(maxlen=20),
                'visibility_history': deque(maxlen=10),
                'contribution_quality': []
            }
    
    def process_audio_frame(self, participant_id, audio_data):
        """Process audio features without external APIs"""
        with self.lock:
            if participant_id not in self.participants_data:
                return
            
            # Extract features locally (volume, pace, pauses)
            features = self._extract_audio_features(audio_data)
            self.audio_features.append({
                'participant_id': participant_id,
                'timestamp': time.time(),
                **features
            })
            
            # Update speaking activity
            if features['volume'] > 0.1:  # Threshold for speaking
                self.participants_data[participant_id]['last_spoke'] = time.time()
                self.participants_data[participant_id]['speaking_history'].append({
                    'time': time.time(),
                    'duration': 0.5,
                    'intensity': features['volume']
                })
    
    def _extract_audio_features(self, audio_data):
        """Local audio analysis without API"""
        # Simulate feature extraction from base64 audio
        # In production, use webrtcvad or similar
        import random
        return {
            'volume': random.uniform(0, 1),
            'pitch': random.uniform(80, 400),
            'pace': random.uniform(0.5, 2.0),
            'pause_ratio': random.uniform(0, 0.5)
        }
    
    def process_video_frame(self, participant_id, image_data):
        """Process video frame for engagement and emotion"""
        with self.lock:
            if participant_id not in self.participants_data:
                return
            
            # Local analysis using simple heuristics
            # In production, use lightweight models like MobileFaceNet
            analysis = self._analyze_frame_locally(image_data)
            
            self.participants_data[participant_id]['emotion_history'].append(
                analysis['engagement']
            )
            self.participants_data[participant_id]['visibility_history'].append(
                analysis['visible']
            )
            
            self.video_buffer.append({
                'participant_id': participant_id,
                'timestamp': time.time(),
                **analysis
            })
    
    def _analyze_frame_locally(self, image_data):
        """Local video analysis without API"""
        # Analyze base64 image size/color distribution as proxy for engagement
        try:
            img_bytes = base64.b64decode(image_data.split(',')[1] if ',' in image_data else image_data)
            # Simple heuristic: larger images = more detail = likely more engaged
            engagement = min(len(img_bytes) / 50000, 1.0)
            
            return {
                'visible': len(img_bytes) > 1000,
                'engagement': engagement,
                'looking_at_camera': engagement > 0.5,
                'timestamp': time.time()
            }
        except:
            return {'visible': False, 'engagement': 0, 'looking_at_camera': False}
    
    def process_transcription(self, participant_id, text):
        """Process speech-to-text locally or from browser"""
        with self.lock:
            if participant_id not in self.participants_data:
                return
            
            timestamp = time.time()
            words = text.split()
            
            self.participants_data[participant_id]['total_words'] += len(words)
            self.participants_data[participant_id]['speaking_history'].append({
                'time': timestamp,
                'text': text,
                'word_count': len(words)
            })
            
            # Local sentiment analysis using VADER-like heuristics
            sentiment = self._analyze_sentiment(text)
            
            self.transcript_buffer.append({
                'participant_id': participant_id,
                'text': text,
                'sentiment': sentiment,
                'timestamp': timestamp
            })
            
            # Store in DB
            conn = sqlite3.connect(DATABASE)
            c = conn.cursor()
            c.execute('''INSERT INTO transcriptions 
                        (meeting_id, participant_id, text, sentiment, timestamp)
                        VALUES (?, ?, ?, ?, ?)''',
                     (self.meeting_id, participant_id, text, sentiment, 
                      datetime.fromtimestamp(timestamp)))
            conn.commit()
            conn.close()
            
            return sentiment
    
    def _analyze_sentiment(self, text):
        """Local sentiment analysis using keyword heuristics"""
        positive_words = ['good', 'great', 'excellent', 'agree', 'yes', 'love', 'perfect', 'thanks', 'awesome']
        negative_words = ['bad', 'wrong', 'disagree', 'no', 'hate', 'terrible', 'problem', 'issue', 'concern']
        question_words = ['what', 'how', 'why', 'when', 'where', 'who', '?']
        
        text_lower = text.lower()
        pos_count = sum(1 for w in positive_words if w in text_lower)
        neg_count = sum(1 for w in negative_words if w in text_lower)
        q_count = sum(1 for w in question_words if w in text_lower)
        
        sentiment = (pos_count - neg_count) / max(len(text.split()), 1)
        sentiment += q_count * 0.1  # Questions indicate engagement
        
        return max(-1, min(1, sentiment))
    
    def calculate_effectiveness(self):
        """Real-time meeting effectiveness score"""
        with self.lock:
            now = time.time()
            duration = now - self.start_time
            
            if duration < 30:  # Need minimum data
                return self.effectiveness_metrics, []
            
            # 1. Participation Balance (Gini coefficient inverse)
            speaking_times = []
            for pid, data in self.participants_data.items():
                total_time = sum(h.get('duration', 0) for h in data['speaking_history'])
                speaking_times.append(total_time)
            
            if speaking_times and sum(speaking_times) > 0:
                gini = self._gini_coefficient(speaking_times)
                self.effectiveness_metrics['participation_balance'] = 1 - gini
            
            # 2. Sentiment Trend
            if self.transcript_buffer:
                recent_sentiments = [t['sentiment'] for t in list(self.transcript_buffer)[-10:]]
                self.effectiveness_metrics['sentiment_trend'] = np.mean(recent_sentiments)
            
            # 3. Engagement Score
            engagement_scores = []
            for pid, data in self.participants_data.items():
                if data['emotion_history']:
                    engagement_scores.append(np.mean(list(data['emotion_history'])))
            self.effectiveness_metrics['engagement_score'] = np.mean(engagement_scores) if engagement_scores else 0.5
            
            # 4. Meeting Pace (words per minute variance)
            if len(self.transcript_buffer) > 5:
                recent_texts = list(self.transcript_buffer)[-5:]
                word_counts = [len(t['text'].split()) for t in recent_texts]
                self.effectiveness_metrics['meeting_pace'] = 1 - min(np.std(word_counts) / 10, 1)
            
            # Overall effectiveness (weighted)
            overall = (
                self.effectiveness_metrics['participation_balance'] * 0.3 +
                (self.effectiveness_metrics['sentiment_trend'] + 1) / 2 * 0.2 +
                self.effectiveness_metrics['engagement_score'] * 0.3 +
                self.effectiveness_metrics['meeting_pace'] * 0.2
            )
            
            self.effectiveness_metrics['overall'] = overall
            
            # Generate interventions
            interventions = self._generate_interventions()
            
            return self.effectiveness_metrics, interventions
    
    def _gini_coefficient(self, x):
        """Calculate Gini coefficient for inequality"""
        if sum(x) == 0:
            return 0
        sorted_x = sorted(x)
        n = len(x)
        cumsum = np.cumsum(sorted_x)
        return (n + 1 - 2 * sum(cumsum) / cumsum[-1]) / n
    
    def _generate_interventions(self):
        """Generate smart interventions based on real-time analysis"""
        interventions = []
        now = time.time()
        
        # Check for quiet participants
        for pid, data in self.participants_data.items():
            time_since_last = now - data['last_spoke']
            
            if time_since_last > 600 and time_since_last < 615:  # 10 minutes
                # Check if they've spoken at all
                if data['total_words'] < 50:
                    interventions.append({
                        'type': 'inclusion',
                        'severity': 'high',
                        'target': pid,
                        'message': f"💡 Intervention: Ask {data['name']} for input—they haven't contributed in 10 minutes",
                        'suggestion': f"Try: '{data['name']}, what's your perspective on this?'",
                        'rationale': f"Participation imbalance detected. {data['name']} has only spoken {data['total_words']} words."
                    })
                else:
                    interventions.append({
                        'type': 'engagement',
                        'severity': 'medium',
                        'target': pid,
                        'message': f"💡 {data['name']} hasn't spoken recently—check if they're following along",
                        'suggestion': f"Try quick check-in: 'Does that make sense, {data['name']}?'",
                        'rationale': "10 minutes of silence may indicate confusion or disengagement"
                    })
        
        # Check for dominant speakers
        if len(self.participants_data) > 2:
            speaking_times = [(pid, sum(h.get('duration', 0) for h in data['speaking_history'])) 
                             for pid, data in self.participants_data.items()]
            total_time = sum(t[1] for t in speaking_times)
            
            if total_time > 0:
                for pid, stime in speaking_times:
                    if stime / total_time > 0.6:  # Speaking >60% of time
                        interventions.append({
                            'type': 'facilitation',
                            'severity': 'medium',
                            'target': 'group',
                            'message': f"⚠️ Speaking time imbalance: {self.participants_data[pid]['name']} is dominating ({int(stime/total_time*100)}%)",
                            'suggestion': "Try: 'Let's hear from others—any different perspectives?'",
                            'rationale': "Dominant speaker may inhibit diverse viewpoints"
                        })
                        break
        
        # Sentiment alert
        if self.effectiveness_metrics['sentiment_trend'] < -0.3:
            interventions.append({
                'type': 'mood',
                'severity': 'high',
                'target': 'group',
                'message': "⚠️ Negative sentiment detected in recent discussion",
                'suggestion': "Acknowledge concerns: 'I sense some frustration—let's address that'",
                'rationale': "Sentiment analysis indicates growing negativity"
            })
        
        # Topic drift (simple check: question ratio)
        if len(self.transcript_buffer) > 10:
            recent = list(self.transcript_buffer)[-10:]
            question_ratio = sum(1 for t in recent if '?' in t['text']) / 10
            if question_ratio > 0.5:
                interventions.append({
                    'type': 'focus',
                    'severity': 'low',
                    'target': 'group',
                    'message': "📝 Many questions detected—meeting may be going in circles",
                    'suggestion': "Suggest parking lot: 'Let's table that for later and focus on...'",
                    'rationale': "High question-to-statement ratio suggests confusion"
                })
        
        # Filter out recent duplicates
        new_interventions = []
        for inv in interventions:
            key = f"{inv['type']}_{inv.get('target', 'group')}"
            last_time = self.intervention_history.get(key, 0)
            if now - last_time > 300:  # Don't repeat within 5 minutes
                new_interventions.append(inv)
                self.intervention_history[key] = now
        
        # Store in DB
        if new_interventions:
            conn = sqlite3.connect(DATABASE)
            c = conn.cursor()
            for inv in new_interventions:
                c.execute('''INSERT INTO interventions 
                            (meeting_id, type, message, triggered_at)
                            VALUES (?, ?, ?, ?)''',
                         (self.meeting_id, inv['type'], inv['message'], datetime.now()))
            conn.commit()
            conn.close()
        
        return new_interventions
    
    def get_participant_insights(self, participant_id):
        """Generate insights for specific participant"""
        if participant_id not in self.participants_data:
            return {}
        
        data = self.participants_data[participant_id]
        
        return {
            'speaking_time': sum(h.get('duration', 0) for h in data['speaking_history']),
            'word_count': data['total_words'],
            'avg_sentiment': np.mean([t['sentiment'] for t in self.transcript_buffer 
                                     if t['participant_id'] == participant_id]) if self.transcript_buffer else 0,
            'engagement_trend': list(data['emotion_history']),
            'interruptions_caused': data['interruptions'],
            'attention_score': np.mean(list(data['emotion_history'])) if data['emotion_history'] else 0
        }

def generate_meeting_id():
    return hashlib.md5(str(time.time()).encode()).hexdigest()[:12]

# Routes
@app.route('/')
def index():
    return render_template('index.html')

@app.route('/create-meeting', methods=['POST'])
def create_meeting():
    data = request.json
    meeting_id = generate_meeting_id()
    admin_id = generate_meeting_id()
    
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute('''INSERT INTO meetings (id, name, admin_id, created_at, status)
                 VALUES (?, ?, ?, ?, ?)''',
              (meeting_id, data.get('name', 'Untitled Meeting'), 
               admin_id, datetime.now(), 'active'))
    conn.commit()
    conn.close()
    
    # Initialize analyzer
    meetings[meeting_id] = {
        'analyzer': MeetingAnalyzer(meeting_id),
        'admin_id': admin_id,
        'participants': {}
    }
    
    return jsonify({
        'meeting_id': meeting_id,
        'admin_id': admin_id,
        'join_url': f'/join/{meeting_id}'
    })

@app.route('/join/<meeting_id>')
def join_page(meeting_id):
    return render_template('meeting.html', meeting_id=meeting_id)

@app.route('/api/meeting/<meeting_id>/status')
def meeting_status(meeting_id):
    if meeting_id not in meetings:
        return jsonify({'error': 'Meeting not found'}), 404
    
    analyzer = meetings[meeting_id]['analyzer']
    metrics, interventions = analyzer.calculate_effectiveness()
    
    return jsonify({
        'participants': len(meetings[meeting_id]['participants']),
        'metrics': metrics,
        'interventions': interventions,
        'duration': time.time() - analyzer.start_time
    })

# Socket.IO events
@socketio.on('connect')
def handle_connect():
    print('Client connected')

@socketio.on('join-meeting')
def handle_join(data):
    meeting_id = data['meeting_id']
    participant_id = data.get('participant_id', generate_meeting_id())
    name = data.get('name', 'Anonymous')
    is_admin = data.get('is_admin', False)
    
    if meeting_id not in meetings:
        emit('error', {'message': 'Meeting not found'})
        return
    
    join_room(meeting_id)
    
    # Verify admin
    if is_admin and data.get('admin_key') != meetings[meeting_id]['admin_id']:
        emit('error', {'message': 'Invalid admin credentials'})
        return
    
    # Add participant
    meetings[meeting_id]['participants'][participant_id] = {
        'name': name,
        'is_admin': is_admin,
        'sid': request.sid
    }
    
    meetings[meeting_id]['analyzer'].add_participant(participant_id, name)
    
    # Store in DB
    conn = sqlite3.connect(DATABASE)
    c = conn.cursor()
    c.execute('''INSERT INTO participants (id, meeting_id, name, role, joined_at)
                 VALUES (?, ?, ?, ?, ?)''',
              (participant_id, meeting_id, name, 'admin' if is_admin else 'participant', datetime.now()))
    conn.commit()
    conn.close()
    
    emit('joined', {
        'participant_id': participant_id,
        'is_admin': is_admin,
        'participants': [
            {'id': pid, 'name': p['name'], 'is_admin': p['is_admin']}
            for pid, p in meetings[meeting_id]['participants'].items()
        ]
    })
    
    # Notify others
    emit('participant-joined', {
        'id': participant_id,
        'name': name,
        'is_admin': is_admin
    }, room=meeting_id, include_self=False)
    
    # Start analysis thread if not running
    if meeting_id not in analysis_threads:
        thread = threading.Thread(target=analysis_loop, args=(meeting_id,))
        thread.daemon = True
        analysis_threads[meeting_id] = thread
        thread.start()

@socketio.on('video-frame')
def handle_video_frame(data):
    meeting_id = data['meeting_id']
    participant_id = data['participant_id']
    image_data = data['frame']
    
    if meeting_id in meetings:
        meetings[meeting_id]['analyzer'].process_video_frame(participant_id, image_data)

@socketio.on('audio-data')
def handle_audio_data(data):
    meeting_id = data['meeting_id']
    participant_id = data['participant_id']
    audio_data = data['audio']
    
    if meeting_id in meetings:
        meetings[meeting_id]['analyzer'].process_audio_frame(participant_id, audio_data)

@socketio.on('transcription')
def handle_transcription(data):
    meeting_id = data['meeting_id']
    participant_id = data['participant_id']
    text = data['text']
    
    if meeting_id in meetings:
        sentiment = meetings[meeting_id]['analyzer'].process_transcription(participant_id, text)
        
        # Broadcast to all participants
        emit('new-transcription', {
            'participant_id': participant_id,
            'name': meetings[meeting_id]['participants'][participant_id]['name'],
            'text': text,
            'sentiment': sentiment,
            'timestamp': time.time()
        }, room=meeting_id)

@socketio.on('disconnect')
def handle_disconnect():
    # Find and remove participant
    for meeting_id, meeting_data in meetings.items():
        for pid, pdata in list(meeting_data['participants'].items()):
            if pdata['sid'] == request.sid:
                leave_room(meeting_id)
                del meeting_data['participants'][pid]
                
                # Update DB
                conn = sqlite3.connect(DATABASE)
                c = conn.cursor()
                c.execute('UPDATE participants SET left_at = ? WHERE id = ?',
                         (datetime.now(), pid))
                conn.commit()
                conn.close()
                
                emit('participant-left', {'id': pid}, room=meeting_id)
                break

def analysis_loop(meeting_id):
    """Background loop for continuous analysis"""
    while meeting_id in meetings:
        try:
            analyzer = meetings[meeting_id]['analyzer']
            metrics, interventions = analyzer.calculate_effectiveness()
            
            # Send updates to admin
            admin_sids = [pdata['sid'] for pid, pdata in meetings[meeting_id]['participants'].items() 
                         if pdata['is_admin']]
            
            for sid in admin_sids:
                socketio.emit('analytics-update', {
                    'metrics': metrics,
                    'interventions': interventions,
                    'participant_insights': {
                        pid: analyzer.get_participant_insights(pid)
                        for pid in meetings[meeting_id]['participants']
                    }
                }, room=sid)
            
            # Send interventions to all if severe
            for inv in interventions:
                if inv['severity'] == 'high':
                    socketio.emit('intervention', inv, room=meeting_id)
            
            time.sleep(5)  # Update every 5 seconds
            
        except Exception as e:
            print(f"Analysis error: {e}")
            time.sleep(5)

if __name__ == '__main__':
    socketio.run(app, debug=True, host='0.0.0.0', port=5000)