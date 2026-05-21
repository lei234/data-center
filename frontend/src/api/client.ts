import axios from 'axios';

const username = import.meta.env.VITE_API_USERNAME || 'admin';
const password = import.meta.env.VITE_API_PASSWORD || '';

const authHeader = password ? 'Basic ' + btoa(`${username}:${password}`) : undefined;

export const apiClient = axios.create({
  baseURL: import.meta.env.VITE_API_BASE_URL || '/api',
  timeout: 30000,
  headers: {
    'Content-Type': 'application/json',
    ...(authHeader ? { 'Authorization': authHeader } : {}),
  },
});

apiClient.interceptors.response.use(
  response => response,
  error => {
    if (error.response?.status === 401) {
      console.error('Authentication failed');
    }
    return Promise.reject(error);
  }
);
