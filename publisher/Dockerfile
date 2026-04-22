FROM node:20-alpine

WORKDIR /app

COPY package*.json ./
RUN npm install --omit=dev

COPY shared ./shared
COPY publisher ./publisher

EXPOSE 3000

CMD ["node", "publisher/index.js"]