import { useState, useRef, useEffect, useCallback } from 'react'
import { marked } from 'marked'
import DOMPurify from 'dompurify'
import { chatAPI } from '../api'
import { usePortal } from '../context/PortalContext'
import QueryResultBlock from '../components/QueryResultBlock'
import { ArrowRightIcon, PlusIcon, SendIcon, SparklesIcon, UserIcon } from '../components/Icons'

const EXECUTIVE_SUGGESTIONS = [
  'Summarize total marketplace GMV and storefront revenue',
  'Which product categories drive the highest revenue?',
  'Show the session-to-purchase conversion funnel',
  'How do customer review scores and late deliveries compare?',
  'Compare storefront revenue across device types',
  'Top acquisition channels by revenue and conversion rate',
]

const ANALYST_SUGGESTIONS = [
  "What's the total revenue?",
  'Show me the top 5 product categories by sales',
  'How many customers do we have?',
  'Show conversion funnel analysis',
  'Revenue breakdown by device type',
  "What's the average review score?",
]

function escapeHtml(str) {
  return String(str)
    .replace(/&/g, '&amp;')
    .replace(/</g, '&lt;')
    .replace(/>/g, '&gt;')
    .replace(/"/g, '&quot;')
    .replace(/'/g, '&#39;')
}

const safeRenderer = new marked.Renderer()
safeRenderer.html = ({ text }) => escapeHtml(text)
safeRenderer.image = ({ text }) => escapeHtml(text || '')
safeRenderer.link = function ({ href, title, tokens }) {
  const label = this.parser.parseInline(tokens)
  if (!href || !/^(https?:\/\/|\/(?!\/))/i.test(href)) {
    return label
  }
  const titleAttr = title ? ` title="${escapeHtml(title)}"` : ''
  return `<a href="${escapeHtml(href)}" target="_blank" rel="noopener noreferrer"${titleAttr}>${label}</a>`
}

const SANITIZE_OPTIONS = {
  ALLOWED_TAGS: [
    'p', 'br', 'strong', 'em', 'del', 'code', 'pre', 'blockquote',
    'ul', 'ol', 'li', 'h1', 'h2', 'h3', 'h4', 'h5', 'h6',
    'table', 'thead', 'tbody', 'tr', 'th', 'td', 'hr', 'a',
  ],
  ALLOWED_ATTR: ['href', 'title', 'target', 'rel'],
  ALLOW_DATA_ATTR: false,
}

function parseMarkdown(text) {
  const rawHtml = marked.parse(text || '', {
    breaks: true,
    gfm: true,
    renderer: safeRenderer,
  })
  return DOMPurify.sanitize(rawHtml, SANITIZE_OPTIONS)
}

const newConversationId = () => `portal-${Date.now()}-${Math.random().toString(36).slice(2, 8)}`

export default function ChatPage() {
  const { isExecutive } = usePortal()
  const [messages, setMessages] = useState([])
  const [input, setInput] = useState('')
  const [loading, setLoading] = useState(false)
  const [apiSuggestions, setApiSuggestions] = useState(null)
  const [conversationId, setConversationId] = useState(newConversationId)
  const messagesEndRef = useRef(null)
  const textareaRef = useRef(null)
  const abortRef = useRef(null)

  useEffect(() => {
    const controller = new AbortController()
    chatAPI.suggestions({ signal: controller.signal })
      .then((res) => {
        if (!controller.signal.aborted && res?.suggestions?.length) {
          setApiSuggestions(res.suggestions)
        }
      })
      .catch(() => {})
    return () => {
      controller.abort()
      abortRef.current?.abort()
    }
  }, [])

  const scrollToBottom = useCallback(() => {
    messagesEndRef.current?.scrollIntoView({ behavior: 'smooth' })
  }, [])

  useEffect(() => {
    scrollToBottom()
  }, [messages, loading, scrollToBottom])

  useEffect(() => {
    if (textareaRef.current) {
      textareaRef.current.style.height = 'auto'
      textareaRef.current.style.height = Math.min(textareaRef.current.scrollHeight, 120) + 'px'
    }
  }, [input])

  const sendMessage = async (text) => {
    const msg = text || input.trim()
    if (!msg || loading) return

    const controller = new AbortController()
    abortRef.current = controller

    setInput('')
    setMessages((prev) => [...prev, { role: 'user', content: msg }])
    setLoading(true)

    try {
      const res = await chatAPI.send(msg, conversationId, { signal: controller.signal })
      if (controller.signal.aborted) return
      setMessages((prev) => [
        ...prev,
        {
          role: 'assistant',
          content: res.response,
          queries: res.queries || [],
        },
      ])
    } catch (err) {
      if (err?.name === 'AbortError' || controller.signal.aborted) return
      setMessages((prev) => [
        ...prev,
        {
          role: 'assistant',
          content: 'Unable to reach the analytics service right now. Please try again in a moment.',
        },
      ])
    } finally {
      if (abortRef.current === controller) {
        setLoading(false)
      }
    }
  }

  const handleKeyDown = (e) => {
    if (e.key === 'Enter' && !e.shiftKey) {
      e.preventDefault()
      sendMessage()
    }
  }

  const resetChat = () => {
    abortRef.current?.abort()
    abortRef.current = null
    setLoading(false)
    const prevId = conversationId
    setConversationId(newConversationId())
    chatAPI.reset(prevId).catch(() => {})
    setMessages([])
  }

  const isEmpty = messages.length === 0
  const activeSuggestions = isExecutive
    ? EXECUTIVE_SUGGESTIONS
    : apiSuggestions || ANALYST_SUGGESTIONS

  return (
    <div className="chat-container">
      {/* Header */}
      <div className="chat-topbar">
        <div className="page-header" style={{ marginBottom: 0 }}>
          <h1>AI Analyst</h1>
          <p>Ask natural-language questions across marketplace, customer, and clickstream metrics.</p>
        </div>
        {messages.length > 0 && (
          <button type="button" className="btn" onClick={resetChat}>
            <PlusIcon size={14} />
            <span>New thread</span>
          </button>
        )}
      </div>

      {/* Messages */}
      <div className="chat-messages">
        {isEmpty && (
          <div className="chat-welcome">
            <div className="chat-welcome-badge">
              <SparklesIcon size={20} />
            </div>
            <h2>What would you like to analyze?</h2>
            <p>
              {isExecutive
                ? 'Ask strategic questions about revenue, margins, customer satisfaction, or funnel performance and receive instant charts and executive summaries.'
                : 'Explore your Iceberg lakehouse with natural language. LakeBot generates validated Trino SQL, executes it against Gold models, and charts the results.'}
            </p>
            <div className="chat-suggestions-grid">
              {activeSuggestions.map((s, i) => (
                <button
                  key={i}
                  type="button"
                  className="prompt-card"
                  onClick={() => sendMessage(s)}
                >
                  <span>{s}</span>
                  <ArrowRightIcon size={14} />
                </button>
              ))}
            </div>
          </div>
        )}

        {messages.map((msg, i) => (
          <div key={i} className={`chat-msg ${msg.role}`}>
            <div className="chat-msg-avatar">
              {msg.role === 'user' ? <UserIcon size={15} /> : <SparklesIcon size={15} />}
            </div>
            <div className="chat-msg-body">
              <div dangerouslySetInnerHTML={{ __html: parseMarkdown(msg.content || '') }} />
              {msg.queries?.map((q, j) => (
                <QueryResultBlock key={j} result={q} />
              ))}
            </div>
          </div>
        ))}

        {loading && (
          <div className="chat-msg assistant">
            <div className="chat-msg-avatar">
              <SparklesIcon size={15} />
            </div>
            <div className="chat-msg-body">
              <div className="typing-indicator">
                <span /><span /><span />
              </div>
            </div>
          </div>
        )}

        <div ref={messagesEndRef} />
      </div>

      {/* Input */}
      <div className="chat-input-wrapper">
        <div className="chat-input">
          <textarea
            ref={textareaRef}
            value={input}
            onChange={(e) => setInput(e.target.value)}
            onKeyDown={handleKeyDown}
            placeholder="Ask a question about revenue, orders, customers, or funnel conversion…"
            rows={1}
            disabled={loading}
          />
          <button
            type="button"
            className="chat-send-btn"
            onClick={() => sendMessage()}
            disabled={!input.trim() || loading}
            title="Send message"
            aria-label="Send message"
          >
            <SendIcon size={15} />
          </button>
        </div>
      </div>
    </div>
  )
}
