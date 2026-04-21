const NODES = [5001, 5002, 5003];
const WS_BASE_URL = 'ws://localhost';
let eventCount = 0;
let electionCount = 0;
let startTime = Date.now();
let websockets = {};
let nodeStatusData = {}; // Cache to draw the network diagram

// Initialize dashboard
document.addEventListener('DOMContentLoaded', () => {
    initializeWebSockets();
    setInterval(updateUptime, 1000);
});

function initializeWebSockets() {
    NODES.forEach(port => {
        connectWebSocket(port);
    });
}

function connectWebSocket(port) {
    const ws = new WebSocket(`${WS_BASE_URL}:${port}/ws`);
    
    ws.onopen = () => {
        console.log(`WebSocket connected to node ${port}`);
        websockets[port] = ws;
    };
    
    ws.onmessage = (event) => {
        try {
            const message = JSON.parse(event.data);
            if (message.type === 'status') {
                handleStatusUpdate(message.data);
            } else if (message.type === 'event') {
                addEventToFeed(message.data);
                updateStats(message.data);
            } else if (message.type === 'response') {
                if (message.status === 'error') {
                    console.warn(`Node ${port} error:`, message.message);
                }
            }
        } catch (e) {
            console.error('Failed to parse WebSocket message:', e);
        }
    };
    
    ws.onclose = () => {
        console.warn(`WebSocket closed for node ${port}. Retrying in 2 seconds...`);
        delete websockets[port];
        handleStatusUpdate({
            port: port,
            state: 'dead',
            term: '?',
            log_length: 0,
            commit_index: 0,
            last_applied: 0,
            is_alive: false
        });
        setTimeout(() => connectWebSocket(port), 2000);
    };

    ws.onerror = (err) => {
        console.error(`WebSocket error for node ${port}:`, err);
    };
}

function handleStatusUpdate(data) {
    nodeStatusData[data.port] = data;
    renderNodes();
    drawNetworkTopology();
    updateLeaderStatus();
    renderLogs();
    
    // Update global log entries count
    let maxLogs = 0;
    Object.values(nodeStatusData).forEach(node => {
        if (node && node.log && node.log.length > maxLogs) {
            maxLogs = node.log.length;
        }
    });
    const logEl = document.getElementById('logEntriesCount');
    if (logEl) {
        logEl.textContent = maxLogs;
    }
}

function renderNodes() {
    if (document.getElementById('pauseUpdates').checked) return;
    
    const nodesGrid = document.getElementById('nodesGrid');
    nodesGrid.innerHTML = '';
    
    NODES.forEach(port => {
        const data = nodeStatusData[port];
        if (data) {
            const nodeCard = createNodeCard(data);
            nodesGrid.appendChild(nodeCard);
        }
    });
}

function updateLeaderStatus() {
    let leader = 'No leader elected';
    Object.values(nodeStatusData).forEach(data => {
        if (data && data.state === 'leader' && data.is_alive) {
            leader = `👑 Node ${data.port} (Term ${data.term})`;
        }
    });
    document.getElementById('leaderStatus').textContent = leader;
}

function createNodeCard(data) {
    const card = document.createElement('div');
    const stateClass = data.is_alive === false ? 'dead' : data.state;
    card.className = `node-card ${stateClass}`;

    const statusIcon = {
        'leader': '👑',
        'candidate': '🤝',
        'follower': '👤',
        'dead': '💩'
    }[stateClass] || '❓';

    const statusColor = {
        'leader': 'leader',
        'candidate': 'candidate',
        'follower': 'follower',
        'dead': 'dead'
    }[stateClass];

    card.innerHTML = `
        <div class="node-header">
            <h3>Node ${data.port}</h3>
            <span class="node-status-badge ${statusColor}"></span>
        </div>
        <div class="node-status">
            <span>${statusIcon}</span>
            <span>${data.state.toUpperCase()}</span>
        </div>
        ${data.state === 'leader' ? '<div class="node-leader-badge">Leader</div>' : ''}
        <div class="node-info">
            <div class="node-info-row">
                <span class="node-info-label">Term:</span>
                <span class="node-info-value">${data.term}</span>
            </div>
            <div class="node-info-row">
                <span class="node-info-label">Log Entries:</span>
                <span class="node-info-value">${data.log ? data.log.length : 0}</span>
            </div>
            <div class="node-info-row">
                <span class="node-info-label">Commit Index:</span>
                <span class="node-info-value">${data.commit_index || 0}</span>
            </div>
            <div class="node-info-row">
                <span class="node-info-label">Last Applied:</span>
                <span class="node-info-value">${data.last_applied || 0}</span>
            </div>
        </div>
    `;

    return card;
}

function renderLogs() {
    if (document.getElementById('pauseUpdates').checked) return;
    
    const logsGrid = document.getElementById('logsGrid');
    if (!logsGrid) return;
    
    logsGrid.innerHTML = '';
    
    NODES.forEach(port => {
        const data = nodeStatusData[port];
        if (data && data.log) {
            const logCard = document.createElement('div');
            logCard.className = 'log-card';
            
            let tableHTML = `
                <h3>Node ${port} Logs</h3>
                <div class="log-table-container">
                    <table class="log-table">
                        <thead>
                            <tr>
                                <th>Idx</th>
                                <th>Term</th>
                                <th>Command</th>
                            </tr>
                        </thead>
                        <tbody>
            `;
            
            if (data.log.length === 0) {
                tableHTML += `<tr><td colspan="3" style="text-align: center; color: #64748b; padding: 15px;">No entries</td></tr>`;
            } else {
                data.log.forEach((entry, idx) => {
                    tableHTML += `
                        <tr>
                            <td>${idx}</td>
                            <td>${entry.term}</td>
                            <td><code>${entry.command}</code></td>
                        </tr>
                    `;
                });
            }
            
            tableHTML += `
                        </tbody>
                    </table>
                </div>
            `;
            
            logCard.innerHTML = tableHTML;
            logsGrid.appendChild(logCard);
            
            // Auto-scroll to bottom of logs
            const container = logCard.querySelector('.log-table-container');
            if (container) container.scrollTop = container.scrollHeight;
        }
    });
}

function addEventToFeed(eventData) {
    if (document.getElementById('pauseUpdates').checked) return;

    const eventFeed = document.getElementById('eventFeed');
    
    // Remove placeholder if present
    const placeholder = eventFeed.querySelector('.event-placeholder');
    if (placeholder) placeholder.remove();

    const eventItem = document.createElement('div');
    eventItem.className = 'event-item';
    
    // Attempt to handle timestamp formatting gracefully
    let timeStr = "";
    try {
        const timestampNum = parseFloat(eventData.timestamp);
        if (!isNaN(timestampNum)) {
             timeStr = new Date(timestampNum * 1000).toLocaleTimeString(); // assuming seconds
        } else {
             timeStr = new Date(eventData.timestamp).toLocaleTimeString();
        }
    } catch(e) {
        timeStr = new Date().toLocaleTimeString();
    }
    
    eventItem.innerHTML = `
        <span class="event-time">${timeStr}</span>
        <div class="event-content">
            <div class="event-message">${eventData.message}</div>
            <div class="event-meta">Node: ${eventData.node} | Term: ${eventData.term} | State: ${eventData.state}</div>
        </div>
    `;

    eventFeed.insertBefore(eventItem, eventFeed.firstChild);
    eventCount++;
    
    // Limit to 100 events
    while (eventFeed.children.length > 100) {
        eventFeed.removeChild(eventFeed.lastChild);
    }

    // Auto-scroll if enabled
    if (document.getElementById('autoScroll').checked) {
        eventFeed.scrollTop = 0;
    }

    document.getElementById('totalEvents').textContent = eventCount;
}

function updateStats(eventData) {
    if (eventData.message.includes('Candidate')) {
        electionCount++;
        document.getElementById('electionCount').textContent = electionCount;
    }
}

function updateUptime() {
    const elapsed = Math.floor((Date.now() - startTime) / 1000);
    document.getElementById('uptime').textContent = `${elapsed}s`;
}

function addLogEntry() {
    const command = document.getElementById('commandInput').value;
    
    if (!command.trim()) {
        alert('Please enter a command');
        return;
    }

    // Find the leader and send via its websocket
    let sent = false;
    for (const port of NODES) {
        const data = nodeStatusData[port];
        if (data && data.state === 'leader' && data.is_alive && websockets[port] && websockets[port].readyState === WebSocket.OPEN) {
            websockets[port].send(JSON.stringify({
                action: 'add_log',
                command: command
            }));
            document.getElementById('commandInput').value = '';
            sent = true;
            break;
        }
    }

    if (!sent) {
        alert('Failed to add entry: No active leader available.');
    }
}

function killNode(port) {
    if (!confirm(`Kill Node ${port}? This simulates a node failure.`)) return;
    if (websockets[port] && websockets[port].readyState === WebSocket.OPEN) {
        websockets[port].send(JSON.stringify({ action: 'kill' }));
    } else {
        console.warn(`Cannot kill node ${port}: WebSocket not open.`);
    }
}

function restartNode(port) {
    if (!confirm(`Restart Node ${port}?`)) return;
    if (websockets[port] && websockets[port].readyState === WebSocket.OPEN) {
        websockets[port].send(JSON.stringify({ action: 'restart' }));
    } else {
        console.warn(`Cannot restart node ${port}: WebSocket not open.`);
    }
}

function clearEvents() {
    const eventFeed = document.getElementById('eventFeed');
    eventFeed.innerHTML = '<div class="event-placeholder">Events cleared</div>';
    eventCount = 0;
    document.getElementById('totalEvents').textContent = '0';
}

function drawNetworkTopology() {
    const svg = document.getElementById('networkDiagram');
    if(!svg) return;
    svg.innerHTML = '';
    
    const width = svg.clientWidth;
    const height = svg.clientHeight;
    
    // Get node status
    const nodePositions = [
        { x: width * 0.25, y: height / 2 },
        { x: width * 0.75, y: height * 0.35 },
        { x: width * 0.75, y: height * 0.65 }
    ];

    // Draw connections
    for (let i = 0; i < NODES.length; i++) {
        for (let j = i + 1; j < NODES.length; j++) {
            const line = document.createElementNS('http://www.w3.org/2000/svg', 'line');
            line.setAttribute('x1', nodePositions[i].x);
            line.setAttribute('y1', nodePositions[i].y);
            line.setAttribute('x2', nodePositions[j].x);
            line.setAttribute('y2', nodePositions[j].y);
            line.setAttribute('stroke', '#475569');
            line.setAttribute('stroke-width', '2');
            svg.appendChild(line);
        }
    }

    // Draw nodes
    NODES.forEach((port, index) => {
        const pos = nodePositions[index];
        const data = nodeStatusData[port];
        
        if (data) {
            // Draw circle
            const circle = document.createElementNS('http://www.w3.org/2000/svg', 'circle');
            circle.setAttribute('cx', pos.x);
            circle.setAttribute('cy', pos.y);
            circle.setAttribute('r', '40');
            
            const colors = {
                'leader': '#f59e0b',
                'candidate': '#3b82f6',
                'follower': '#10b981',
                'dead': '#ef4444'
            };
            
            const color = data.is_alive === false ? colors.dead : colors[data.state] || colors.follower;
            circle.setAttribute('fill', color);
            circle.setAttribute('opacity', '0.7');
            svg.appendChild(circle);

            // Draw text
            const text = document.createElementNS('http://www.w3.org/2000/svg', 'text');
            text.setAttribute('x', pos.x);
            text.setAttribute('y', pos.y);
            text.setAttribute('text-anchor', 'middle');
            text.setAttribute('dominant-baseline', 'middle');
            text.setAttribute('fill', 'white');
            text.setAttribute('font-weight', 'bold');
            text.setAttribute('font-size', '14');
            text.textContent = `N${port.toString().slice(-1)}`;
            svg.appendChild(text);

            // Draw label
            const label = document.createElementNS('http://www.w3.org/2000/svg', 'text');
            label.setAttribute('x', pos.x);
            label.setAttribute('y', pos.y + 60);
            label.setAttribute('text-anchor', 'middle');
            label.setAttribute('fill', data.is_alive === false ? '#ef4444' : '#cbd5e1');
            label.setAttribute('font-size', '12');
            label.textContent = data.is_alive === false ? 'DEAD' : data.state.toUpperCase();
            svg.appendChild(label);
        }
    });
}
