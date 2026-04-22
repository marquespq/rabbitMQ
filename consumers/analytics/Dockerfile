FROM node:20-alpine

WORKDIR /app

COPY package*.json ./
RUN npm install --omit=dev

COPY shared ./shared
COPY consumers/analytics ./consumers/analytics

CMD ["node", "consumers/analytics/index.js"]