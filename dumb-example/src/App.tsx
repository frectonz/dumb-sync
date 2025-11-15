import { createCollection, eq, localStorageCollectionOptions, useLiveQuery } from '@tanstack/react-db'
import { nanoid } from 'nanoid';
import z from 'zod'
import "./App.css";

const todoSchema = z.object({
  id: z.string(),
  text: z.string().min(1, "Text is required"),
  completed: z.boolean(),
  createdAt: z.date()
})

const todoCollection = createCollection(
  localStorageCollectionOptions({
    id: 'todos',
    storageKey: 'todos',
    schema: todoSchema,
    getKey: (item) => item.id,
  })
)

function App() {
  const { data: pendingTodos } = useLiveQuery((q) =>
    q.from({ todo: todoCollection })
     .where(({ todo }) => eq(todo.completed, false))
     .orderBy(({ todo }) => todo.createdAt, 'desc')
  );

  const { data: completeTodos } = useLiveQuery((q) =>
    q.from({ todo: todoCollection })
     .where(({ todo }) => eq(todo.completed, true))
     .orderBy(({ todo }) => todo.createdAt, 'desc')
  );

  const addTodo = (text: string) => {
    todoCollection.insert({ id: nanoid(), text, completed: false, createdAt: new Date() });
  }

  const updateText = (id: string, text: string) => {
    todoCollection.update(id, (todo) => {
      todo.text = text;
    })
  };

  const toggleTodo = (id: string) => {
    todoCollection.update(id, (todo) => {
      todo.completed = !todo.completed;
    })
  };

  const handleSubmit = (e: React.FormEvent<HTMLFormElement>) => {
    e.preventDefault();
    const formData = new FormData(e.currentTarget);
    const text = formData.get('text') as string;
    if (text?.trim()) {
      addTodo(text.trim());
      e.currentTarget.reset();
    }
  };

  return (
    <div className="app">
      <div className="container">
        <h1 className="title">TODO APP</h1>
        
        <form onSubmit={handleSubmit} className="add-todo-form">
          <input
            type="text"
            name="text"
            placeholder="Add a new todo..."
            className="todo-input"
          />
          <button type="submit" className="add-button">
            ADD
          </button>
        </form>

        <div className="todos-section">
          <div className="todos-column">
            <h2 className="section-title">PENDING</h2>
            <div className="todos-list">
              {pendingTodos?.map((todo) => (
                <div key={todo.id} className="todo-item">
                  <input
                    type="checkbox"
                    checked={todo.completed}
                    onChange={() => toggleTodo(todo.id)}
                    className="todo-checkbox"
                  />
                  <input
                    type="text"
                    value={todo.text}
                    onChange={(e) => updateText(todo.id, e.target.value)}
                    className="todo-text-input"
                  />
                </div>
              ))}
              {(!pendingTodos || pendingTodos.length === 0) && (
                <div className="empty-state">No pending todos</div>
              )}
            </div>
          </div>

          <div className="todos-column">
            <h2 className="section-title">COMPLETED</h2>
            <div className="todos-list">
              {completeTodos?.map((todo) => (
                <div key={todo.id} className="todo-item completed">
                  <input
                    type="checkbox"
                    checked={todo.completed}
                    onChange={() => toggleTodo(todo.id)}
                    className="todo-checkbox"
                  />
                  <input
                    type="text"
                    value={todo.text}
                    onChange={(e) => updateText(todo.id, e.target.value)}
                    className="todo-text-input"
                  />
                </div>
              ))}
              {(!completeTodos || completeTodos.length === 0) && (
                <div className="empty-state">No completed todos</div>
              )}
            </div>
          </div>
        </div>
      </div>
    </div>
  )
}

export default App
