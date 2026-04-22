FROM node:20-alpine

WORKDIR /app

COPY package*.json ./
RUN npm install --omit=dev

COPY shared ./shared
COPY consumers/logger ./consumers/logger

CMD ["node", "consumers/logger/index.js"]